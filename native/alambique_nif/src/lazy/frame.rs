//! Staging LTX headers/indexes and decoding individual LZ4 page frames.

use crate::bytes::Reader;
use crate::error::{invalid, Result};
use crate::ltx::{
    get_uvarint, trailer_post, Header, HEADER_SIZE, PAGE_FLAG_SIZE, PAGE_HEADER_SIZE, TRAILER_SIZE,
};
use crate::pages;

/// Longest encoding of a page index entry: a page number (5 bytes), an offset
/// and a size (10 bytes each).
const MAX_INDEX_ENTRY: u64 = 25;

/// What an LTX file contributes to the map.
pub struct Staged {
    pub header: Header,
    pub post_apply: u64,
    pub(super) total: u64,
    pub(super) entries: Vec<(u32, u64, u32)>,
    /// File checksum of the trailer, and the hash of the bytes that are not
    /// page frames (`pages::meta_hash`).
    pub(super) file_checksum: u64,
    pub(super) meta: pages::Hash,
}

/// Parses the header, the trailer and the page index of an LTX file from its
/// first bytes (`head`) and its last bytes (`tail`, which end at the end of the
/// file of `total` bytes). `Err(n)` asks for a tail of at least `n` bytes.
pub fn stage_file(
    head: &[u8],
    tail: &[u8],
    total: u64,
) -> Result<std::result::Result<Staged, usize>> {
    let header = Header::from_bytes(head)?;
    header.validate()?;
    if total < (HEADER_SIZE + PAGE_HEADER_SIZE + TRAILER_SIZE + 9) as u64 {
        return invalid("short file");
    }
    let short = TRAILER_SIZE + 8;
    let Some((rest, trailer)) = tail.split_last_chunk::<TRAILER_SIZE>() else {
        return Ok(Err(short));
    };
    let Some((rest, size_field)) = rest.split_last_chunk::<8>() else {
        return Ok(Err(short));
    };
    let mut tr = Reader::new(trailer);
    let (Some(wire_post), Some(file_checksum)) = (tr.u64(), tr.u64()) else {
        return invalid("short trailer");
    };
    let post_apply = trailer_post(&header, wire_post)?;
    let index_len = u64::from_be_bytes(*size_field);
    // The most a valid index takes: at most `commit` entries of three varints,
    // and the terminator. A larger claim would make the host read the file.
    let out_of_range = || crate::error::Error::Invalid("page index size out of range".into());
    let need = index_len
        .checked_add(short as u64)
        .filter(|n| *n <= total && index_len <= MAX_INDEX_ENTRY * u64::from(header.commit) + 1)
        .ok_or_else(out_of_range)?;
    let need = usize::try_from(need).map_err(|_| out_of_range())?;
    if tail.len() < need {
        return Ok(Err(need));
    }
    let index_start = usize::try_from(index_len)
        .ok()
        .and_then(|n| rest.len().checked_sub(n))
        .ok_or_else(out_of_range)?;
    let index = rest.get(index_start..).ok_or_else(out_of_range)?;
    let entries = parse_index(index, header.commit, total)?;
    let meta_head = head
        .first_chunk::<HEADER_SIZE>()
        .ok_or_else(|| crate::error::Error::Invalid("short header".into()))?;
    let meta_tail = tail.get(index_start..).ok_or_else(out_of_range)?;
    let meta = pages::meta_hash(meta_head, meta_tail);
    Ok(Ok(Staged {
        header,
        post_apply,
        total,
        entries,
        file_checksum,
        meta,
    }))
}

/// Decodes the page index: `(pgno, offset, size)` per frame, in page order,
/// every frame inside the file of `total` bytes.
fn parse_index(index: &[u8], commit: u32, total: u64) -> Result<Vec<(u32, u64, u32)>> {
    let mut entries = Vec::new();
    let (mut p, mut prev) = (0usize, 0u32);
    loop {
        let pgno = get_uvarint(index, &mut p)?;
        if pgno == 0 {
            break;
        }
        let offset = get_uvarint(index, &mut p)?;
        let size = get_uvarint(index, &mut p)?;
        let pgno = u32::try_from(pgno)
            .ok()
            .filter(|n| *n <= commit && *n > prev)
            .ok_or_else(|| crate::error::Error::Invalid("page index out of order".into()))?;
        let min_size = (PAGE_HEADER_SIZE + 4) as u64;
        let size = u32::try_from(size)
            .ok()
            .filter(|s| {
                offset >= HEADER_SIZE as u64
                    && u64::from(*s) >= min_size
                    && offset.saturating_add(u64::from(*s)) <= total
            })
            .ok_or_else(|| crate::error::Error::Invalid("page frame outside the file".into()))?;
        prev = pgno;
        entries.push((pgno, offset, size));
    }
    if p != index.len() {
        return invalid("page index size mismatch");
    }
    Ok(entries)
}

/// The frame of `len` bytes at `rel` in a fetched run.
pub fn frame_of(data: &[u8], rel: u32, len: u32) -> Result<&[u8]> {
    data.get(rel as usize..rel as usize + len as usize)
        .ok_or_else(|| crate::error::Error::Invalid("frame outside the fetched data".into()))
}

/// Decompresses one page frame (page header, size prefix, LZ4 block). The
/// frame must be exactly what the page index says: the size flag, and a block
/// that ends where the frame does.
pub fn decode_frame(frame: &[u8], pgno: u32, page_size: u32) -> Result<Vec<u8>> {
    let mut r = Reader::new(frame);
    let (Some(got_pgno), Some(flags), Some(n)) = (r.u32(), r.u16(), r.u32()) else {
        return invalid("short page frame");
    };
    if got_pgno != pgno {
        return invalid(format!("frame is not page {pgno}"));
    }
    if flags != PAGE_FLAG_SIZE {
        return invalid(format!("page {pgno} frame has unexpected flags"));
    }
    let head = PAGE_HEADER_SIZE + 4;
    let block = frame
        .get(head..)
        .filter(|b| u32::try_from(b.len()).is_ok_and(|len| len == n))
        .ok_or_else(|| {
            crate::error::Error::Invalid(format!("page {pgno} frame length differs from its size"))
        })?;
    let mut page = vec![0u8; page_size as usize];
    let got = lz4_flex::block::decompress_into(block, &mut page)
        .map_err(|e| crate::error::Error::Invalid(format!("decompress page {pgno}: {e}")))?;
    if got != page.len() {
        return invalid(format!("page {pgno} decompressed to {got} bytes"));
    }
    Ok(page)
}
