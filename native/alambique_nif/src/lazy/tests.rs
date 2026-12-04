use std::fs::File;
use std::path::Path;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use crate::dbsum::fold;
use crate::ltx::{
    page_crc, verify, Encoder, Header, CHECKSUM_FLAG, HEADER_FLAG_NO_CHECKSUM, HEADER_SIZE,
    PAGE_HEADER_SIZE, TRAILER_SIZE,
};
use crate::pages;
use crate::sums::Sums;

use super::{closed, decode_frame, key, opened, stage_file, Lazy, Run};

const PS: u32 = 512;

fn page(pgno: u32, fill: u8) -> Vec<u8> {
    (0..PS)
        .map(|i| fill.wrapping_add((i % 13) as u8) ^ pgno.to_le_bytes()[0])
        .collect()
}

/// An LTX file with `pages` (in ascending order) and database size `commit`.
fn ltx(min: u64, commit: u32, pages: &[(u32, u8)]) -> Vec<u8> {
    let h = Header {
        page_size: PS,
        commit,
        min_txid: min,
        max_txid: min,
        timestamp: 1,
        pre_apply: if min == 1 { 0 } else { CHECKSUM_FLAG | 1 },
        post_apply: CHECKSUM_FLAG | 1,
        flags: HEADER_FLAG_NO_CHECKSUM,
        ..Default::default()
    };
    let mut enc = Encoder::new(h).unwrap();
    for (p, f) in pages {
        enc.add_page(*p, &page(*p, *f)).unwrap();
    }
    enc.finish().unwrap()
}

fn stage_all(lazy: &Lazy, idx: u32, file: &[u8]) {
    let total = file.len() as u64;
    let tail = &file[file.len().saturating_sub(40)..];
    let staged = match stage_file(&file[..HEADER_SIZE], tail, total).unwrap() {
        Ok(s) => s,
        Err(n) => stage_file(&file[..HEADER_SIZE], &file[file.len() - n..], total)
            .unwrap()
            .ok()
            .unwrap(),
    };
    let snapshot = staged.header.is_snapshot();
    lazy.stage(idx, staged);
    lazy.apply(idx).unwrap();
    assert_eq!(snapshot, idx == 0);
}

#[test]
fn an_index_entry_that_wraps_around_is_rejected() {
    let header = Header {
        page_size: PS,
        commit: 1,
        min_txid: 1,
        max_txid: 1,
        flags: crate::ltx::HEADER_FLAG_NO_CHECKSUM,
        post_apply: crate::ltx::CHECKSUM_FLAG | 1,
        ..Default::default()
    };
    let index: Vec<u8> = [1, u64::MAX - 5, 100, 0]
        .into_iter()
        .flat_map(varint)
        .collect();
    let mut tail = index.clone();
    tail.extend_from_slice(&(index.len() as u64).to_be_bytes());
    tail.extend_from_slice(&[0; TRAILER_SIZE]);
    let total = 1 << 40;
    assert!(stage_file(&header.to_bytes(), &tail, total).is_err());
}

#[test]
fn a_frame_longer_than_four_gib_is_rejected() {
    let header = Header {
        page_size: PS,
        commit: 1,
        min_txid: 1,
        max_txid: 1,
        flags: crate::ltx::HEADER_FLAG_NO_CHECKSUM,
        post_apply: crate::ltx::CHECKSUM_FLAG | 1,
        ..Default::default()
    };
    let index: Vec<u8> = [1, 100, 5 << 30, 0].into_iter().flat_map(varint).collect();
    let mut tail = index.clone();
    tail.extend_from_slice(&(index.len() as u64).to_be_bytes());
    tail.extend_from_slice(&[0; TRAILER_SIZE]);
    let total = 1 << 40;
    // The size must not be cut to 32 bits and then accepted.
    assert!(stage_file(&header.to_bytes(), &tail, total).is_err());
}

#[test]
fn a_commit_without_matching_pages_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(1)).unwrap();
    // A snapshot of 2^24 pages (a 256 MiB map) that carries one page.
    let huge = ltx(1, 1 << 24, &[(1, 1)]);
    let staged = stage_file(&huge[..HEADER_SIZE], &huge, huge.len() as u64)
        .unwrap()
        .ok()
        .unwrap();
    lazy.stage(0, staged);
    assert!(lazy.apply(0).is_err());
    assert!(lazy.inner().map.capacity() < 1 << 20);
}

#[test]
fn an_increment_that_skips_the_pages_it_adds_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(1)).unwrap();
    let (a, _) = files();
    stage_all(&lazy, 0, &a);
    // Grows from 6 to 1 << 24 pages with the page 7 only.
    let b = ltx(2, 1 << 24, &[(7, 1)]);
    let staged = stage_file(&b[..HEADER_SIZE], &b, b.len() as u64)
        .unwrap()
        .ok()
        .unwrap();
    lazy.stage(1, staged);
    assert!(lazy.apply(1).is_err());
    assert_eq!(lazy.inner().map.len(), 6, "the map is left as it was");
}

#[test]
fn an_index_size_beyond_what_commit_allows_is_rejected() {
    let f = ltx(1, 3, &[(1, 1), (2, 1), (3, 1)]);
    let total = f.len() as u64;
    let mut tail = f.clone();
    let at = tail.len() - TRAILER_SIZE - 8;
    tail[at..at + 8].copy_from_slice(&(total - 24).to_be_bytes());
    // Only the end of the file is at hand: the index would need all of it.
    let tail = &tail[tail.len() - 40..];
    assert!(stage_file(&f[..HEADER_SIZE], tail, total).is_err());
}

fn varint(mut v: u64) -> Vec<u8> {
    let mut out = Vec::new();
    while v >= 0x80 {
        out.push(v.to_le_bytes()[0] | 0x80);
        v >>= 7;
    }
    out.push(v.to_le_bytes()[0]);
    out
}

/// The `size` bytes at `offset` of `file`.
fn bytes_at(file: &[u8], offset: u64, size: u32) -> &[u8] {
    let start = usize::try_from(offset).unwrap();
    &file[start..start + usize::try_from(size).unwrap()]
}

fn frame<'a>(file: &'a [u8], run: &Run, i: usize) -> &'a [u8] {
    let (_, rel, len) = run.pages[i];
    bytes_at(file, run.offset + u64::from(rel), len)
}

fn files() -> (Vec<u8>, Vec<u8>) {
    // Snapshot of 6 pages, then a file that rewrites 2 and grows to 7.
    (
        ltx(1, 6, &(1..=6).map(|p| (p, 1)).collect::<Vec<_>>()),
        ltx(2, 7, &[(2, 9), (7, 9)]),
    )
}

#[test]
fn newest_file_wins_and_shrinks_apply() {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(1)).unwrap();
    let (a, b) = files();
    stage_all(&lazy, 0, &a);
    stage_all(&lazy, 1, &b);
    // A third file shrinks the database to 5 pages and rewrites page 1.
    let c = ltx(3, 5, &[(1, 4)]);
    let staged = stage_file(&c[..HEADER_SIZE], &c, c.len() as u64)
        .unwrap()
        .ok()
        .unwrap();
    lazy.stage(2, staged);
    lazy.apply(2).unwrap();
    lazy.ready().unwrap();
    assert_eq!(lazy.progress(), (5, 5));
    assert_eq!(
        std::fs::metadata(dir.path().join("db")).unwrap().len(),
        5 * PS as u64
    );
    let g = lazy.inner();
    assert_eq!(g.map[0].file, 2);
    assert_eq!(g.map[1].file, 1);
    assert_eq!(g.map[2].file, 0);
}

#[test]
fn a_page_without_a_source_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(1)).unwrap();
    // No snapshot: page 1 of 2 has no source.
    let b = ltx(2, 2, &[(2, 1)]);
    let staged = stage_file(&b[..HEADER_SIZE], &b, b.len() as u64)
        .unwrap()
        .ok()
        .unwrap();
    lazy.stage(0, staged);
    assert!(lazy.apply(0).is_err());
}

#[test]
fn a_small_tail_asks_for_more() {
    let (a, _) = files();
    let total = a.len() as u64;
    let need = stage_file(&a[..HEADER_SIZE], &a[a.len() - 24..], total)
        .unwrap()
        .err()
        .unwrap();
    assert!(need > 24);
    assert!(stage_file(&a[..HEADER_SIZE], &a[a.len() - need..], total)
        .unwrap()
        .is_ok());
}

#[test]
fn install_makes_pages_local_and_completes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let lazy = Lazy::create(&path, PS, Duration::from_secs(1)).unwrap();
    let (a, b) = files();
    stage_all(&lazy, 0, &a);
    stage_all(&lazy, 1, &b);
    lazy.ready().unwrap();
    assert_eq!(lazy.progress(), (7, 7));
    let mut order = Vec::new();
    while let Some(run) = lazy.next_batch(u64::MAX) {
        let file = if run.file == 0 { &a } else { &b };
        for (i, (p, _, _)) in run.pages.iter().enumerate() {
            let data = decode_frame(frame(file, &run, i), *p, PS).unwrap();
            order.push(*p);
            lazy.install(*p, &data).unwrap();
        }
    }
    assert!(lazy.is_complete());
    // Pages 2 and 7 come from the second file.
    let disk = std::fs::read(&path).unwrap();
    assert_eq!(&disk[PS as usize..2 * PS as usize], &page(2, 9)[..]);
    assert_eq!(&disk[2 * PS as usize..3 * PS as usize], &page(3, 1)[..]);
    assert_eq!(order.len(), 7);
    let expected = fold(
        &(1..=7)
            .map(|p| page_crc(p, &page(p, if p == 2 || p == 7 { 9 } else { 1 })))
            .collect::<Vec<_>>(),
    );
    assert_eq!(lazy.verify(expected), Ok(true));
    assert!(lazy.verify(expected ^ 1).is_err());
}

#[test]
fn small_files_are_fetched_whole_and_checked() {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(1)).unwrap();
    let (a, b) = files();
    stage_all(&lazy, 0, &a);
    stage_all(&lazy, 1, &b);
    lazy.ready().unwrap();
    lazy.set_whole_max(b.len() as u64);
    // The newest file is small enough: its run is the whole object. The
    // older, larger one stays a run of frames.
    let run = lazy.miss_run(7, 1).unwrap();
    assert_eq!((run.file, run.offset, run.len), (1, 0, b.len() as u64));
    assert_eq!(run.pages.len(), 2);
    assert!(lazy.verify_whole(1, &b).is_ok());
    let mut bad = b.clone();
    bad[HEADER_SIZE + 12] ^= 1;
    assert!(lazy.verify_whole(1, &bad).is_err());
    // A run of frames has nothing to check.
    assert!(lazy.verify_whole(0, &bad[..40]).is_ok());
    lazy.set_whole_max(0);
    assert!(lazy.miss_run(7, 1).unwrap().len < b.len() as u64);
}

#[test]
fn a_frame_with_other_flags_or_another_length_is_rejected() {
    let file = ltx(1, 1, &[(1, 1)]);
    let (_, start, len) = verify(&file).unwrap().2[0];
    let frame = &file[start..start + len];
    assert!(decode_frame(frame, 1, PS).is_ok());
    let mut flags = frame.to_vec();
    flags[5] = 0;
    assert!(decode_frame(&flags, 1, PS).is_err());
    flags[5] = 1;
    flags[4] = 1;
    assert!(decode_frame(&flags, 1, PS).is_err());
    // Bytes past the block, and a block cut short.
    let mut longer = frame.to_vec();
    longer.push(0);
    assert!(decode_frame(&longer, 1, PS).is_err());
    assert!(decode_frame(&frame[..frame.len() - 1], 1, PS).is_err());
}

#[test]
fn a_frame_whose_declared_length_is_not_the_rest_is_rejected() {
    // The block itself is intact: only the length prefix is wrong, so the
    // decompressor alone would accept it.
    let file = ltx(1, 1, &[(1, 1)]);
    let (_, start, len) = verify(&file).unwrap().2[0];
    let frame = &file[start..start + len];
    let at = PAGE_HEADER_SIZE..PAGE_HEADER_SIZE + 4;
    let declared = u32::from_be_bytes(frame[at.clone()].try_into().unwrap());
    for other in [declared - 1, declared + 1] {
        let mut bad = frame.to_vec();
        bad[at.clone()].copy_from_slice(&other.to_be_bytes());
        assert!(decode_frame(&bad, 1, PS).is_err());
    }
}

/// The plan of `files()` with every page installed, `damage` applied to
/// the page as it is installed.
fn fetched(damage: impl Fn(u32, &mut Vec<u8>)) -> (tempfile::TempDir, Lazy, Vec<u8>, Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(1)).unwrap();
    let (a, b) = files();
    stage_all(&lazy, 0, &a);
    stage_all(&lazy, 1, &b);
    lazy.ready().unwrap();
    while let Some(run) = lazy.next_batch(u64::MAX) {
        let file = if run.file == 0 { &a } else { &b };
        for (i, (p, _, _)) in run.pages.iter().enumerate() {
            let mut data = decode_frame(frame(file, &run, i), *p, PS).unwrap();
            damage(*p, &mut data);
            lazy.install(*p, &data).unwrap();
        }
    }
    (dir, lazy, a, b)
}

/// The database checksum of the pages of `files()`.
fn database_checksum() -> u64 {
    fold(
        &(1..=7)
            .map(|p| page_crc(p, &page(p, if p == 2 || p == 7 { 9 } else { 1 })))
            .collect::<Vec<_>>(),
    )
}

#[test]
fn whole_objects_match_the_pages_that_were_read() {
    let (_dir, lazy, a, b) = fetched(|_, _| {});
    assert_eq!(lazy.verify(database_checksum()), Ok(true));
    // The newest version of each page: five from the first file, two from
    // the second.
    assert_eq!(lazy.check_object(0, &a).unwrap(), 5);
    assert_eq!(lazy.check_object(1, &b).unwrap(), 2);
    // An object that is another file of the plan lacks the pages.
    assert!(lazy.check_object(0, &b).is_err());
    // A damaged object, and a valid one with other pages.
    let mut bad = a.clone();
    bad[HEADER_SIZE + 12] ^= 1;
    assert!(lazy.check_object(0, &bad).is_err());
    let other = ltx(1, 6, &(1..=6).map(|p| (p, 2)).collect::<Vec<_>>());
    assert!(lazy.check_object(0, &other).is_err());
}

#[test]
fn whole_objects_are_compared_only_when_every_page_is_local() {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(1)).unwrap();
    let (a, b) = files();
    stage_all(&lazy, 0, &a);
    stage_all(&lazy, 1, &b);
    lazy.ready().unwrap();
    assert!(lazy.check_object(0, &a).is_err());
}

/// Each damage below leaves the database checksum as it was: a CRC is
/// linear, so errors whose CRCs add up to nothing cancel in the fold. The
/// comparison with the whole object still refuses them.
fn assert_blind_fold_but_refused(damage: impl Fn(u32, &mut Vec<u8>)) {
    let (_dir, lazy, a, b) = fetched(damage);
    assert_eq!(
        lazy.verify(database_checksum()),
        Ok(true),
        "the damage must cancel in the fold"
    );
    assert!(lazy.check_object(0, &a).is_err() || lazy.check_object(1, &b).is_err());
}

#[test]
fn the_same_error_on_two_pages_is_refused() {
    assert_blind_fold_but_refused(|p, d| {
        if p == 1 || p == 3 {
            *d.last_mut().unwrap() ^= 0x55;
        }
    });
}

#[test]
fn a_page_installed_after_the_plan_is_complete_keeps_the_comparison() {
    let (_dir, lazy, a, b) = fetched(|_, _| {});
    // A read that was under way delivers a page after the last one: no
    // page is missing, so `install` calls `finish` again.
    assert!(lazy.install(3, &page(3, 2)).unwrap());
    // `finish` must not empty `owner`, nor the recorded CRC change.
    assert_eq!(lazy.check_object(0, &a).unwrap(), 5);
    assert_eq!(lazy.check_object(1, &b).unwrap(), 2);
}

#[test]
fn errors_a_b_and_a_xor_b_on_three_pages_are_refused() {
    assert_blind_fold_but_refused(|p, d| {
        let error = match p {
            1 => 0x01,
            3 => 0x02,
            4 => 0x03,
            _ => 0,
        };
        *d.last_mut().unwrap() ^= error;
    });
}

#[test]
fn two_pages_that_swap_contents_are_refused() {
    assert_blind_fold_but_refused(|p, d| match p {
        3 => *d = page(4, 1),
        4 => *d = page(3, 1),
        _ => {}
    });
}

#[test]
fn an_error_that_is_a_multiple_of_the_crc_polynomial_is_refused() {
    // The polynomial as a message: the CRC of the page does not change.
    assert_blind_fold_but_refused(|p, d| {
        if p == 5 {
            let n = d.len();
            d[n - 9] ^= 0x80;
            d[n - 1] ^= 0xD8;
        }
    });
}

// Page hashes (the sidecar of `pages`).

/// Stages `file` from copies of its head and tail that `tamper` changes.
fn stage_tampered(lazy: &Lazy, idx: u32, file: &[u8], tamper: impl Fn(&mut Vec<u8>, &mut Vec<u8>)) {
    let mut head = file[..HEADER_SIZE].to_vec();
    let mut tail = file.to_vec();
    tamper(&mut head, &mut tail);
    let staged = stage_file(&head, &tail, file.len() as u64)
        .unwrap()
        .ok()
        .unwrap();
    lazy.stage(idx, staged);
}

/// A plan with `file` staged as file 0 and not applied yet.
fn lazy_with(file: &[u8]) -> (tempfile::TempDir, Lazy) {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(1)).unwrap();
    stage_tampered(&lazy, 0, file, |_, _| {});
    (dir, lazy)
}

fn index_at(tail: &[u8]) -> usize {
    let at = tail.len() - TRAILER_SIZE - 8;
    let len = usize::try_from(u64::from_be_bytes(tail[at..at + 8].try_into().unwrap())).unwrap();
    at - len
}

#[test]
fn a_sidecar_of_the_file_covers_it() {
    let (a, _) = files();
    let (_dir, lazy) = lazy_with(&a);
    lazy.stage_hashes(0, &pages::build(9, &a).unwrap(), 9, 1, 1)
        .unwrap();
    assert_eq!(lazy.covered(), vec![0]);
    assert!(lazy.hashes_of(0).is_some());
    // Staging again, as a rejected candidate is replaced, drops it.
    stage_tampered(&lazy, 0, &a, |_, _| {});
    assert!(lazy.covered().is_empty() && lazy.hashes_of(0).is_none());
}

#[test]
fn a_sidecar_that_differs_from_the_file_in_any_byte_it_binds_is_refused() {
    let (a, b) = files();
    let side = pages::build(9, &a).unwrap();
    type Tamper = Box<dyn Fn(&mut Vec<u8>, &mut Vec<u8>)>;
    let cases: Vec<(&str, Tamper)> = vec![
        (
            "timestamp",
            Box::new(|h: &mut Vec<u8>, _: &mut Vec<u8>| h[39] ^= 1),
        ),
        (
            "timestamp high byte",
            Box::new(|h: &mut Vec<u8>, _: &mut Vec<u8>| h[33] ^= 1),
        ),
        (
            "node id",
            Box::new(|h: &mut Vec<u8>, _: &mut Vec<u8>| h[75] ^= 1),
        ),
        (
            "index entry",
            Box::new(|_: &mut Vec<u8>, t: &mut Vec<u8>| {
                let at = index_at(t) + 2;
                t[at] ^= 1;
            }),
        ),
        (
            "file checksum",
            Box::new(|_: &mut Vec<u8>, t: &mut Vec<u8>| *t.last_mut().unwrap() ^= 1),
        ),
    ];
    for (what, tamper) in cases {
        let (_dir, lazy) = lazy_with(&a);
        stage_tampered(&lazy, 0, &a, tamper);
        assert!(lazy.stage_hashes(0, &side, 9, 1, 1).is_err(), "{what}");
        assert!(lazy.covered().is_empty(), "{what}");
    }
    // A sidecar that is intact and says something else than the file: each
    // field the restore binds is checked on its own.
    for (at, what) in [
        (6, "level"),
        (15, "min TXID"),
        (23, "max TXID"),
        (27, "page size"),
        (39, "file checksum"),
        (47, "object size"),
        (67, "page number"),
    ] {
        let (_dir, lazy) = lazy_with(&a);
        let forged = pages::forge_at(&side, at).unwrap();
        assert!(lazy.stage_hashes(0, &forged, 9, 1, 1).is_err(), "{what}");
        assert!(lazy.covered().is_empty(), "{what}");
    }
    let (_dir, lazy) = lazy_with(&a);
    assert!(lazy.stage_hashes(0, &side, 0, 1, 1).is_err(), "level");
    assert!(lazy.stage_hashes(0, &side, 9, 1, 2).is_err(), "txid range");
    assert!(lazy.stage_hashes(1, &side, 9, 1, 1).is_err(), "not staged");
    let other = pages::build(9, &b).unwrap();
    assert!(lazy.stage_hashes(0, &other, 9, 1, 1).is_err(), "other file");
    assert!(lazy.covered().is_empty());
}

/// Frames of `a` for `pgnos` as a fetched run, with the frame of page 3
/// taken from `evil` when given.
fn run_of(a: &[u8], evil: Option<&[u8]>, pgnos: &[u32]) -> (Vec<u8>, Vec<(u32, u32, u32)>) {
    let (mut data, mut pages) = (Vec::new(), Vec::new());
    for &p in pgnos {
        let src = if p == 3 { evil.unwrap_or(a) } else { a };
        let (_, start, len) = *verify(src).unwrap().2.iter().find(|f| f.0 == p).unwrap();
        pages.push((
            p,
            u32::try_from(data.len()).unwrap(),
            u32::try_from(len).unwrap(),
        ));
        data.extend_from_slice(&src[start..start + len]);
    }
    (data, pages)
}

#[test]
fn a_run_is_checked_whole_against_the_sidecar() {
    let (a, _) = files();
    let evil = ltx(
        1,
        6,
        &(1..=6)
            .map(|p| (p, if p == 3 { 2 } else { 1 }))
            .collect::<Vec<_>>(),
    );
    let (_dir, lazy) = lazy_with(&a);
    lazy.stage_hashes(0, &pages::build(9, &a).unwrap(), 9, 1, 1)
        .unwrap();
    let (data, pages) = run_of(&a, None, &[1, 2, 3, 4]);
    assert_eq!(lazy.check_hashes(0, &data, &pages).unwrap(), None);
    // Page 3 is wrong, after two that are right: the run is refused as
    // a whole, and the caller installs none of it.
    let (data, pages) = run_of(&a, Some(&evil), &[1, 2, 3, 4]);
    assert_eq!(lazy.check_hashes(0, &data, &pages).unwrap(), Some(3));
}

#[test]
fn a_file_without_a_sidecar_has_nothing_to_check() {
    let (a, _) = files();
    let evil = ltx(
        1,
        6,
        &(1..=6)
            .map(|p| (p, if p == 3 { 2 } else { 1 }))
            .collect::<Vec<_>>(),
    );
    let (_dir, lazy) = lazy_with(&a);
    let (data, pages) = run_of(&a, Some(&evil), &[1, 2, 3]);
    assert_eq!(lazy.check_hashes(0, &data, &pages).unwrap(), None);
}

#[test]
fn the_whole_object_says_whether_the_sidecar_or_the_range_was_wrong() {
    let (a, _) = files();
    let side = pages::build(9, &a).unwrap();

    // The sidecar is right: the range was wrong, the file stays covered.
    let (_dir, lazy) = lazy_with(&a);
    lazy.stage_hashes(0, &side, 9, 1, 1).unwrap();
    assert!(lazy.settle_hashes(0, &a).unwrap());
    assert_eq!(lazy.covered(), vec![0]);

    // One page hash of the sidecar is wrong (and sealed): it is dropped.
    let bad = pages::forge(&side).unwrap();
    let (_dir, lazy) = lazy_with(&a);
    lazy.stage_hashes(0, &bad, 9, 1, 1).unwrap();
    assert!(!lazy.settle_hashes(0, &a).unwrap());
    assert!(lazy.covered().is_empty() && lazy.hashes_of(0).is_none());
    // Nothing left to compare against: the same answer.
    assert!(!lazy.settle_hashes(0, &a).unwrap());

    // The object itself is damaged: that is an error, not a verdict on
    // the sidecar, which stays.
    let (_dir, lazy) = lazy_with(&a);
    lazy.stage_hashes(0, &side, 9, 1, 1).unwrap();
    let mut damaged = a.clone();
    damaged[HEADER_SIZE + 12] ^= 1;
    assert!(lazy.settle_hashes(0, &damaged).is_err());
    assert_eq!(lazy.covered(), vec![0]);
}

#[test]
fn a_complete_plan_frees_the_hashes_and_keeps_which_files_were_covered() {
    let (a, _) = files();
    let (_dir, lazy) = lazy_with(&a);
    lazy.stage_hashes(0, &pages::build(9, &a).unwrap(), 9, 1, 1)
        .unwrap();
    lazy.apply(0).unwrap();
    lazy.ready().unwrap();
    while let Some(run) = lazy.next_batch(u64::MAX) {
        for (i, (p, _, _)) in run.pages.iter().enumerate() {
            let data = decode_frame(frame(&a, &run, i), *p, PS).unwrap();
            lazy.install(*p, &data).unwrap();
        }
    }
    assert!(lazy.is_complete());
    assert!(lazy.hashes_of(0).is_none());
    assert_eq!(lazy.covered(), vec![0]);
}

/// Descriptors of this process that point at `path`.
fn descriptors(path: &Path) -> usize {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter(|e| std::fs::read_link(e.as_ref().unwrap().path()).is_ok_and(|l| l == path))
        .count()
}

#[test]
#[cfg_attr(miri, ignore)]
fn the_descriptor_of_a_plan_stays_open_while_sqlite_has_the_file_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let lazy = Lazy::create(&path, PS, Duration::from_secs(1)).unwrap();
    let key = key(&path);
    assert_eq!(descriptors(&key), 1);

    // Closing it now would drop the POSIX locks of SQLite's own
    // descriptors on the file.
    opened(&key);
    opened(&key);
    drop(lazy);
    assert_eq!(descriptors(&key), 1);
    closed(&key);
    assert_eq!(descriptors(&key), 1);
    closed(&key);
    assert_eq!(descriptors(&key), 0);

    // With no SQLite file open it closes at once.
    drop(Lazy::create(&path, PS, Duration::from_secs(1)).unwrap());
    assert_eq!(descriptors(&key), 0);
}

#[test]
fn runs_join_adjacent_pages_of_one_file() {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(1)).unwrap();
    let (a, b) = files();
    stage_all(&lazy, 0, &a);
    stage_all(&lazy, 1, &b);
    lazy.ready().unwrap();
    let run = lazy.miss_run(3, 3).unwrap();
    assert_eq!(
        (run.file, run.pages.iter().map(|p| p.0).collect::<Vec<_>>()),
        (0, vec![3, 4, 5])
    );
    assert_eq!(run.len, run.pages.iter().map(|p| p.2 as u64).sum::<u64>());
    // The background walks the files from the newest, in runs of the given
    // size. Page 2 sits between pages 1 and 3 in the first file but lives
    // in the second: its old frame is read to join the pages around it.
    let pages = |r: &Run| r.pages.iter().map(|p| p.0).collect::<Vec<_>>();
    let newest = lazy.next_batch(u64::MAX).unwrap();
    assert_eq!((newest.file, pages(&newest)), (1, vec![2, 7]));
    let oldest = lazy.next_batch(u64::MAX).unwrap();
    assert_eq!((oldest.file, pages(&oldest)), (0, vec![1, 3, 4, 5, 6]));
    // The run spans the old frame of page 2 as well.
    assert!(oldest.len > oldest.pages.iter().map(|p| p.2 as u64).sum::<u64>());
    assert!(lazy.next_batch(u64::MAX).is_none());
    // A failed fetch gives its pages back.
    lazy.requeue(&[1, 3]);
    assert_eq!(lazy.next_batch(u64::MAX).unwrap().pages[0].0, 1);
}

#[test]
fn a_read_waits_for_its_page_and_asks_once() {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Arc::new(Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(5)).unwrap());
    let (a, b) = files();
    stage_all(&lazy, 0, &a);
    stage_all(&lazy, 1, &b);
    lazy.ready().unwrap();
    let (tx, rx) = mpsc::channel();
    let tx = Mutex::new(tx);
    lazy.attach(Arc::new(move |m| tx.lock().unwrap().send(m).unwrap()));

    let reader = {
        let lazy = lazy.clone();
        std::thread::spawn(move || lazy.before_read(2 * PS as u64 + 10, 20))
    };
    let miss = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(miss.pgno, 3);
    assert_eq!(miss.file, 0);
    let second = {
        let lazy = lazy.clone();
        std::thread::spawn(move || lazy.before_read(2 * PS as u64, PS as u64))
    };
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        rx.try_recv().is_err(),
        "the second reader must not ask again"
    );
    let data = decode_frame(bytes_at(&a, miss.offset, miss.size), 3, PS).unwrap();
    lazy.install(3, &data).unwrap();
    assert_eq!(reader.join().unwrap(), Ok(()));
    assert_eq!(second.join().unwrap(), Ok(()));
}

#[test]
fn a_failed_or_late_fetch_fails_the_read_and_the_next_one_asks_again() {
    let dir = tempfile::tempdir().unwrap();
    // Miri runs slowly enough to outlast a short wait.
    let wait = Duration::from_millis(if cfg!(miri) { 3000 } else { 200 });
    let lazy = Arc::new(Lazy::create(&dir.path().join("db"), PS, wait).unwrap());
    let (a, b) = files();
    stage_all(&lazy, 0, &a);
    stage_all(&lazy, 1, &b);
    lazy.ready().unwrap();
    let (tx, rx) = mpsc::channel();
    let tx = Mutex::new(tx);
    lazy.attach(Arc::new(move |m| tx.lock().unwrap().send(m).unwrap()));

    // Nobody answers: the wait ends.
    assert!(lazy
        .before_read(0, 10)
        .unwrap_err()
        .contains("not fetched in time"));
    assert_eq!(rx.try_recv().unwrap().pgno, 1);
    // An explicit failure ends the wait at once and names the reason.
    let l2 = lazy.clone();
    let t = std::thread::spawn(move || l2.before_read(0, 10));
    assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap().pgno, 1);
    lazy.fail(1, "store down".into());
    assert_eq!(t.join().unwrap(), Err("store down".into()));
    // Later reads ask again.
    let _ = lazy.before_read(0, 10);
    assert_eq!(rx.try_recv().unwrap().pgno, 1);
    // Aborting fails everything.
    lazy.abort("cell stopped".into());
    assert_eq!(lazy.before_read(0, 10), Err("cell stopped".into()));
}

#[test]
fn local_writes_are_never_replaced_by_a_late_fetch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let lazy = Lazy::create(&path, PS, Duration::from_secs(1)).unwrap();
    let (a, b) = files();
    stage_all(&lazy, 0, &a);
    stage_all(&lazy, 1, &b);
    lazy.ready().unwrap();
    // The database writes whole page 3 locally.
    lazy.before_write(2 * PS as u64, PS as u64).unwrap();
    let new = vec![0xEE; PS as usize];
    std::os::unix::fs::FileExt::write_all_at(
        &File::options().write(true).open(&path).unwrap(),
        &new,
        2 * PS as u64,
    )
    .unwrap();
    // The old page arrives late.
    let e = lazy.inner().map[2];
    let old = decode_frame(bytes_at(&a, e.offset, e.size), 3, PS).unwrap();
    lazy.install(3, &old).unwrap();
    assert_eq!(
        &std::fs::read(&path).unwrap()[2 * PS as usize..3 * PS as usize],
        &new[..]
    );
    // Its base CRC is still the store's, for the final check.
    assert_eq!(lazy.inner().crc[2], page_crc(3, &old));
    // A partial write to a missing page waits for it.
    assert!(lazy.before_write(PS as u64 + 5, 10).is_err());
}

#[test]
fn truncation_drops_the_pages_past_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(1)).unwrap();
    let (a, b) = files();
    stage_all(&lazy, 0, &a);
    stage_all(&lazy, 1, &b);
    lazy.ready().unwrap();
    lazy.on_truncate(3 * PS as u64);
    assert!(lazy.inner().is_local(5));
    assert!(!lazy.inner().is_local(2));
    // A late page 5 does not extend the file.
    let e = lazy.inner().map[4];
    let data = decode_frame(bytes_at(&a, e.offset, e.size), 5, PS).unwrap();
    lazy.install(5, &data).unwrap();
    assert_eq!(std::fs::metadata(&lazy.path).unwrap().len(), 7 * PS as u64);
    assert_eq!(lazy.inner().pages, 3);
}

#[test]
fn sums_are_handed_over_once_per_page() {
    let dir = tempfile::tempdir().unwrap();
    let lazy = Lazy::create(&dir.path().join("db"), PS, Duration::from_secs(1)).unwrap();
    let (a, b) = files();
    stage_all(&lazy, 0, &a);
    stage_all(&lazy, 1, &b);
    lazy.ready().unwrap();
    let mut sums = Sums::zeroed(7);
    assert_eq!(lazy.prepare_sums(&mut sums, &[2, 4]), vec![2, 4]);
    let e = lazy.inner().map[3];
    let data = decode_frame(bytes_at(&a, e.offset, e.size), 4, PS).unwrap();
    lazy.install(4, &data).unwrap();
    assert_eq!(lazy.prepare_sums(&mut sums, &[2, 4]), vec![2]);
    assert_eq!(sums.get(3), Some(page_crc(4, &data)));
    // A batch that failed to upload is prepared again from a state without
    // the sums: they are filled again.
    let mut again = Sums::zeroed(7);
    assert_eq!(lazy.prepare_sums(&mut again, &[4]), Vec::<u32>::new());
    assert_eq!(again.get(3), Some(page_crc(4, &data)));
    // Once the batch is captured, the replicator owns the sum.
    lazy.mark_sums(&[4]);
    assert!(sums.set(3, 77));
    assert_eq!(lazy.prepare_sums(&mut sums, &[4]), Vec::<u32>::new());
    assert_eq!(sums.get(3), Some(77));
}

mod props {
    use std::time::Duration;

    use proptest::prelude::*;

    use super::super::{decode_frame, Lazy};
    use super::{frame, ltx, page, stage_all, PS};

    /// A snapshot size, then per increment the new size and rewritten pages.
    fn plan() -> impl Strategy<Value = (u32, Vec<(u32, Vec<u32>)>)> {
        (
            1u32..8,
            prop::collection::vec((1u32..8, prop::collection::vec(1u32..8, 0..4)), 0..4),
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// The background plan fetches every page of the final database once,
        /// from the newest file that has it, and nothing else.
        #[test]
        #[cfg_attr(miri, ignore = "proptest is too slow under Miri")]
        fn the_plan_fetches_each_needed_page_once_from_its_newest_file(
            (first, steps) in plan(),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let lazy = Lazy::create(&path, PS, Duration::from_secs(1)).unwrap();

            // `fills[p - 1]` is the fill of the newest version of page `p`.
            let mut fills: Vec<u8> = vec![0; first as usize];
            let mut files = vec![ltx(1, first, &(1..=first).map(|p| (p, 0)).collect::<Vec<_>>())];
            for (i, (size, writes)) in steps.iter().enumerate() {
                let fill = u8::try_from(i).unwrap() + 1;
                let old = u32::try_from(fills.len()).unwrap();
                let mut touched: Vec<u32> = (old + 1..=*size).collect();
                touched.extend(writes.iter().filter(|p| **p <= *size));
                touched.sort_unstable();
                touched.dedup();
                fills.resize(*size as usize, fill);
                for p in &touched {
                    fills[*p as usize - 1] = fill;
                }
                let pages: Vec<(u32, u8)> = touched.iter().map(|p| (*p, fill)).collect();
                files.push(ltx(i as u64 + 2, *size, &pages));
            }
            for (i, f) in files.iter().enumerate() {
                stage_all(&lazy, u32::try_from(i).unwrap(), f);
            }
            lazy.ready().unwrap();

            let mut fetched = Vec::new();
            while let Some(run) = lazy.next_batch(u64::MAX) {
                for (i, (p, _, _)) in run.pages.iter().enumerate() {
                    let data = decode_frame(frame(&files[run.file as usize], &run, i), *p, PS)
                        .unwrap();
                    prop_assert_eq!(&data, &page(*p, fills[*p as usize - 1]));
                    fetched.push(*p);
                    lazy.install(*p, &data).unwrap();
                }
            }
            fetched.sort_unstable();
            prop_assert_eq!(fetched, (1..=u32::try_from(fills.len()).unwrap()).collect::<Vec<_>>());
            prop_assert!(lazy.is_complete());
            let expected: Vec<u8> = fills
                .iter()
                .enumerate()
                .flat_map(|(i, f)| page(u32::try_from(i).unwrap() + 1, *f))
                .collect();
            prop_assert_eq!(std::fs::read(&path).unwrap(), expected);
        }
    }
}
