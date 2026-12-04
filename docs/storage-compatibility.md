# Storage compatibility

Alambique needs atomic conditional writes on the store: `If-None-Match: *`
and `If-Match`, with failure reported as HTTP 412 (or AWS S3's HTTP 409
`ConditionalRequestConflict` on concurrent conditional writes, and HTTP 404
`NoSuchKey` on an `If-Match` write to a missing key). `Alambique.Store.S3`
normalizes all three to `{:error, :precondition_failed}` so lease fencing and
the circuit breaker handle them uniformly. The shared contract suite
(`Alambique.StoreContract`) checks this against the in-memory store and,
under the `:seaweedfs` tag, against a real server; `test/s3_cloud_compat_test.exs`
checks AWS S3 and Cloudflare R2 protocol quirks against an in-process HTTP stub
and provides an opt-in `:cloud_s3` live suite for real cloud buckets.

At every start the instance checks this on a scratch object under each
store's prefix (`<prefix>/store-check/<random>`, four puts and a delete, then
removed): a create repeated, and a replace with a wrong etag, must both give
412, and a replace with the right etag must succeed. A store that fails refuses
the start with `{:error, {:store_not_conformant, location_id, failed}}`, where
`failed` lists `:if_none_match` and/or `:if_match`. If the store cannot be
reached for the check, the start logs a warning and goes on. Once a store
version is known to pass, `check_store: false` skips it (design section 3).
For a store this page does not list, keep the check on until it passes.

## SeaweedFS 4.48

Status: **passes**. Image `chrislusf/seaweedfs:4.48`.

The contract suite includes two races, each repeated over 5 keys:

- 50 concurrent `If-None-Match: *` puts to one key: exactly one `200`, 49 `412`.
- 50 concurrent `If-Match` puts with the same etag: exactly one winner.

The suite passes on this version. How to run it is in
[contributing.md](contributing.md).

Limitation: the server serializes conditional writes to one key. A writer that
races others can wait longer than an uncontended put. Set a receive timeout
above that wait when many nodes can race for one lease.

Other behavior of this store that the S3 client accounts for:

- ETags are content hashes, so rewriting identical bytes keeps the etag. The
  in-memory store changes the etag on every put instead; lease objects differ
  on every write because they carry an expiry.
- Metadata header names come back lowercased.

## Store settings Alambique relies on

Alambique needs nothing beyond the conditional writes above. The settings
below are optional protection against loss that Alambique's own rules cannot
see. The versioning and object lock results below are checked on SeaweedFS 4.48.
SeaweedFS support for the other settings is **not verified**; check it on your
version before you count on it.

**Delayed deletions (an Alambique feature, no store setting).** Retention and
the cleanup of a moved cell only mark objects; the reaper deletes them after
`deletion_grace_ms` (default one day, design section 9.1). This covers a
wrong window or a buggy run, not a store-wide mistake.

**Versioning (checked on SeaweedFS 4.48).** A bucket accepts
`PUT ?versioning` with `Status=Enabled`. A delete through `Alambique.Store.S3`
leaves a delete marker as the latest version, and the previous version stays
in `list-object-versions`. Alambique's SeaweedFS tests cover the delete markers,
listings, `scrub` and a cell that moves back to a location while its marked
objects wait for the reaper.

Object lock: `put-object-lock-configuration` with `ObjectLockEnabled=Enabled`
and `DefaultRetention={Mode=GOVERNANCE,Days=1}` was accepted and read back by
SeaweedFS 4.48. A version listed after the delete showed no retention date,
so enforcement of the lock was not observed and must not be relied on.

**Bucket versioning.** With versioning on, a `DELETE` or an overwrite keeps the
old version. It protects against what happens to the bucket outside Alambique:
a script that empties a prefix, an operator mistake, a bug in the reaper that
passes the grace. Alambique does not read versions: recovery means restoring
the versions with the store's tools, then restoring the cell. Cost: deleted
objects still occupy space until a lifecycle rule removes the noncurrent
versions. Set that rule to expire noncurrent versions after at least
`deletion_grace_ms` plus the time you want to keep as a safety net; a shorter
rule makes the store forget what the grace period keeps. Lease objects are
overwritten at every renewal (roughly every `lease_ttl_ms / 3` per awake cell),
so each awake cell adds many noncurrent versions of its lease: keep their
expiry short, or exclude `cells/*/lease` with a lifecycle filter if the store
allows it.

**Object lock on snapshots.** An object lock makes a version immutable until a
date, even for credentials that could delete it. It protects against
ransomware and stolen credentials, which versioning alone does not stop (the
attacker can delete versions too). Object lock needs versioning. `Alambique.Store.S3`
sends no lock headers, so only a bucket *default retention* applies, and it
applies to every object: when Alambique deletes an object the store adds a
delete marker, when it overwrites one (leases, the `trashed` marker) it adds a
version, and the locked versions stay until the retention ends. Set the default
retention to at least `pitr_window_ms + deletion_grace_ms` if you want every
restore point of the window, and the snapshots they start from, to survive such
an attack; the price is that no storage is freed before the retention ends and
that leases add many locked versions. A lock limited to snapshot objects needs
per-object locks (the writer sets a header on `cells/*/0009/*`) or a default
retention per prefix; Alambique does not do the first, and whether SeaweedFS
offers the second is not verified. Snapshots are the only objects a restore
cannot do without; the segments after the newest snapshot are not protected
more than the other objects are.

**Lifecycle rules.** Do not use rules that expire current objects of
`cells/` or `trash/` by age: they delete files that restores or the reaper
still need and make retention's rules meaningless. Rules for noncurrent
versions and for incomplete multipart uploads are safe. Never expire objects
under `trash/` earlier than `deletion_grace_ms`: the manifests would
disappear before their objects, and the objects would stay.

**SeaweedFS.** It is the only store Alambique is tested on. Versioning and
object lock are features of its S3 gateway; which of them 4.48 supports, and
how it lists versions and honors filters, is not verified here.

## Provider compatibility matrix

| Provider | CI status | Notes |
| --- | --- | --- |
| SeaweedFS 4.48 (`chrislusf/seaweedfs:4.48`) | **Tested in CI** (`:seaweedfs`) | Full `Alambique.StoreContract`, conditional write races, lazy restore, compaction, and bucket versioning tests run in CI. |
| AWS S3 | **Stub-tested in CI; opt-in live suite** (`:cloud_s3`) | Derived regional endpoints, virtual-hosted (`path_style: false`) and path-style URLs, SigV4 signing, STS `ExpiredToken` / `TokenRefreshRequired` renewal, HTTP 409 `ConditionalRequestConflict`, HTTP 404 `NoSuchKey` on `If-Match`, ranged `GET` with `If-Match`, and encrypted versioned-bucket lifecycles are covered by stub tests. Live AWS S3 accounts are not run in CI; run `mix test --only cloud_s3 test/s3_cloud_compat_test.exs` against your bucket before production use. |
| Cloudflare R2 | **Stub-tested in CI; opt-in live suite** (`:cloud_s3`) | Custom endpoint (`https://<account-id>.r2.cloudflarestorage.com`), `region: "auto"`, weak/padded ETag normalization (`W/"..."`), conditional writes, and ranged `GET` with `If-Match` are covered by stub tests. Live R2 accounts are not run in CI; run `mix test --only cloud_s3 test/s3_cloud_compat_test.exs` against your bucket before production use. |

## Required IAM and bucket permissions

Alambique only issues object-level S3 calls under `<prefix>/`:

- `s3:ListBucket` (scoped with `s3:prefix` matching `<prefix>/*`)
- `s3:GetObject` (on `arn:aws:s3:::<bucket>/<prefix>/*`)
- `s3:PutObject` (on `arn:aws:s3:::<bucket>/<prefix>/*`)
- `s3:DeleteObject` (on `arn:aws:s3:::<bucket>/<prefix>/*`)

No bucket-administration permissions (`CreateBucket`, `PutBucketVersioning`,
`PutLifecycleConfiguration`) are required at runtime. On Cloudflare R2, an API
token with **Object Read & Write** scoped to the target bucket provides the
equivalent permissions.

For safe lifecycle rules on AWS S3 and Cloudflare R2 with bucket versioning
enabled:

- **Noncurrent version expiration:** expire noncurrent versions after at least
  `deletion_grace_ms` plus your operator recovery window. Optionally add a
  shorter noncurrent expiration rule targeting `<prefix>/cells/*/lease` because
  lease objects are overwritten on every renewal.
- **Incomplete multipart uploads:** abort incomplete multipart uploads after
  1–7 days.
- **Current objects:** never add an age-based expiration rule on current objects
  under `<prefix>/cells/` or `<prefix>/trash/`.

## Running the opt-in cloud suite

To verify a real AWS S3 or Cloudflare R2 bucket against `Store.Conformance`,
concurrent conditional write races, ranged `If-Match` reads, pagination, and an
encrypted cell lifecycle:

```sh
ALAMBIQUE_CLOUD_S3_BUCKET=my-bucket \
ALAMBIQUE_CLOUD_S3_REGION=us-east-1 \
ALAMBIQUE_CLOUD_S3_ACCESS_KEY_ID=... \
ALAMBIQUE_CLOUD_S3_SECRET_ACCESS_KEY=... \
mix test --only cloud_s3 test/s3_cloud_compat_test.exs
```

For Cloudflare R2, also set `ALAMBIQUE_CLOUD_S3_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com`
and `ALAMBIQUE_CLOUD_S3_REGION=auto`. Every test writes under a unique
`alambique-cloud-compat/<random>/` prefix and deletes its objects on exit.
