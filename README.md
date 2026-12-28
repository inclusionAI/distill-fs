# distill_fs

`distill_fs` is a read-only FUSE filesystem for raw disk images and Nydus
RAFS images. The current implementation combines:

- on-demand reads from local or remote storage
- sparse local cache files with bitmap sidecars
- optional chunk-level deduplication backed by LMDB
- an optional local/peer chunk server for chunk sharing
- optional OTLP metrics export

## What The Current Code Actually Supports

- `mount` is implemented on Linux only. On non-Linux targets, mounting returns
  an unsupported-operation error.
- `--src local` mounts a single raw file from the local filesystem.
- `--src oss` mounts a single raw file from a remote backend created from a
  Nydus `BackendConfigV2` JSON file. Despite the flag name, this path is not
  OSS-only. With the current build features it can use OSS, S3, registry, and
  HTTP-proxy backends exposed by `nydus-storage`.
- `--src nydus` mounts a native Nydus RAFS v5 or v6 filesystem from a bootstrap plus backend
  config.
- Optional dedup uses:
  - `ChunkDB`: global content-addressed chunk storage
  - `IndexDB`: per-image offset-to-checksum metadata
- `serve-chunk` exposes a local `ChunkDB` over both TCP and a Unix socket, and
  can cooperate with peers plus an optional Redis-backed chunk ownership index.
- `gc-chunk` and `stats-chunk` operate on `ChunkDB`.

## Important Behavior And Constraints

- The filesystem is read-only.
- Raw-image mounts expose exactly one file at the mountpoint root. That file is
  named by `--name`.
- For raw-image mounts, `--name` must be a single path component. The current
  implementation reuses it as both the mounted filename and the raw-image
  backend identifier.
- For raw-image mounts, `--name` is also used as the dedup metadata identity.
  Reuse the same `--name` only for the same image namespace/content lineage when
  sharing an `image_meta_dir`.
- `--chunk-db-dir` and `--image-meta-dir` must be configured together or both
  omitted.
- The cache layer creates a sidecar bitmap file next to each cache file:
  `<cache path>.bitmap`.
- `--src local` opens the source file read-write. When dedup is enabled, chunks
  that have been persisted to `ChunkDB` may be hole-punched from that file. Use
  a dedicated writable cache copy if you need to preserve the original file
  byte-for-byte.
- In Nydus mode, `--name` is still required by the CLI parser, but it is not
  used by the mounted filesystem.
- With dedup enabled, RAFS v5 and eligible RAFS v6 blobs persist payloads
  only in `ChunkDB`. Without dedup, v5 can use `--cache-dir` for blob ranges
  or fetch them directly. Its reader supports conventional unencrypted chunks.
- Native RAFS v6 uses the Nydus blob device and a writable filecache. With
  `--cache-dir`, mounts reuse the `rafs-v6/` subdirectory. With no directory,
  each mount creates a temporary filecache and removes it on graceful shutdown.
  Native digest-named blobs and batched chunks are supported. Encryption,
  tarfs/ZRan, separate metadata and external blobs are unsupported.
- On graceful shutdown, the CLI joins the FUSE workers and drains queued
  backfill and ChunkDB writes. Existing admission and expiration limits still
  apply. A competing LMDB writer can delay process exit. Supervisors should
  reap the process asynchronously and enforce their own shutdown timeout.
- With dedup enabled, v6 shares plaintext across images only for blobs whose
  bootstrap authenticates the inline chunk-digest table through its blob ToC.
  Other v6 blobs use only their blob-specific filecache. Native reads
  use Nydus digest validation when the blob supplies chunk digests.
- By default, shared reads trust the blob backend and local caches. They use
  the metadata digest as a key without rehashing the payload on local hits,
  backend reads or backfill. Corrupt bytes can be returned and shared across
  images. Use a shared ChunkDB only with trusted data sources and writers.
  Remote peer fetches always verify the requested digest.
- Set `--verify-rafs-origin` to verify decoded backend bytes
  once per shared load on a ChunkDB miss, before serving or backfilling.
  A mismatch fails the read and evicts overlapping read-ahead windows.
  Retry after repairing the origin without clearing the cache directory
  or remounting. Existing ChunkDB hits remain trusted. Enable
  the flag on all writers and start with a clean DB if the old contents
  are suspect. It has no effect without ChunkDB or a known logical digest.
- `gc-chunk --dry-run` only skips deletion. It does not print a deletion plan.

## Build

Prerequisites:

- Rust 1.85.0; `rust-toolchain.toml` installs the matching formatter
- Linux with `/dev/fuse` access for `mount`
- writable directories for cache files, bitmap sidecars, LMDB data, and Unix
  sockets
- optional Redis if you want dynamic peer discovery or a Redis-backed chunk
  index

Build the main binary:

```bash
cargo build --bin distill_fs
```

Run the CLI help:

```bash
cargo run --bin distill_fs -- --help
```

## Static releases

GitHub releases provide `distill-fs-vX.Y.Z-linux-amd64.tar.gz`, `distill-fs-vX.Y.Z-linux-arm64.tar.gz`, and one `SHA256SUMS` covering both archives. Each archive contains the `distill_fs` executable, `manifest.json`, `LICENSE`, `NOTICE`, and the exact `Cargo.lock`. The executable uses musl and has no dynamic loader or shared-library dependencies. Mounting still requires Linux FUSE support and suitable privileges; remote HTTPS backends still need a CA certificate store on the host.

Download a published release from `https://github.com/inclusionAI/distill-fs/releases/download/vX.Y.Z/`, verify the archive against a reviewed SHA-256 pin, extract it, and install `distill_fs` on `PATH`. Keep the license and provenance files with the binary. Production consumers must pin the release URL and checksum in source control; fetching a checksum alongside an unpinned binary is not an independent integrity check.

Build and test an artifact locally with Docker, selecting `amd64` or `arm64` to match the target host:

```bash
docker build --platform linux/arm64 --target test -f ci/release.Dockerfile .
docker build --platform linux/arm64 -f ci/release.Dockerfile \
  --build-arg "SOURCE_REVISION=$(git rev-parse HEAD)" \
  --output type=local,dest=dist .
(cd dist && sha256sum -c SHA256SUMS)
```

Use a clean source checkout for release builds. `manifest.json` records the package version, source commit, musl target, and binary SHA-256. The Docker build checks the ELF for a dynamic interpreter and shared dependencies, then runs the executable in an empty chroot. The test target runs the default test suite against the musl release build; ignored FUSE tests need an explicitly privileged test environment. The pinned build image and `Cargo.lock` fix the toolchain and Rust dependency graph; Alpine build packages are resolved when the build runs, so independently rebuilding a tag is not a byte-for-byte reproducibility guarantee.

The `CI` workflow builds and tests pull requests, `main`, manual runs, and version tags, including real raw, RAFS v5 and RAFS v6 FUSE mount tests using the checksum-pinned Nydus v2.4.0 tool. Non-tag runs upload reviewable Actions artifacts without publishing a release. Pushing a feature branch alone does not trigger the workflow; opening or updating a pull request does. Manual dispatch becomes available once the workflow file exists on the default branch: use Actions → CI → Run workflow, or `gh workflow run release.yml --repo inclusionAI/distill-fs --ref main`. To publish, update the package version and lockfile, merge to `main`, and push a matching `vX.Y.Z` tag (or `vX.Y.Z-rc.N` for a prerelease). The workflow rejects version mismatches and tags outside `main`, then publishes both tested archives without rebuilding in the release job. Existing release assets are never overwritten. Review changes before pushing a release tag.

AKernel selects the architecture-specific archive through its own `builder/distill-fs-versions.env` and `builder/scripts/install-distill-fs.sh`. Publish the distill-fs release first, verify its checksums, and update the AKernel pins. No sandboxd pipeline or gitlink change is required. The distill-fs submodule in AKernel is optional source reference and is no longer a build input.

## CLI Overview

The main binary exposes four subcommands:

| Command | Purpose |
| --- | --- |
| `mount` | Mount a raw image or Nydus filesystem |
| `serve-chunk` | Serve local chunks over TCP and Unix socket, optionally with peer coordination |
| `gc-chunk` | Garbage-collect old/LRU chunks from `ChunkDB` |
| `stats-chunk` | Print lightweight JSON stats for `ChunkDB` |

Global flags:

- `-d`, `--verbose`: enable debug logging

Common operational flags:

- `--daemon`: daemonize the process
- `--pid-file`: PID file path to use with `--daemon`
- `--log-file`: log file path; if set, logs go through the rotating file writer
- `--otel-endpoint`: enable OTLP metrics export

## Mount Modes

### `--src local`

Mount an existing local raw file as a single file in the mountpoint.

Required arguments:

- `--name`: filename exposed inside the mountpoint and dedup metadata key
- `--mountpoint`: FUSE mountpoint
- `--cache-file`: path to the existing local raw file

Example:

```bash
mkdir -p /mnt/raw

cargo run --bin distill_fs -- mount \
  --src local \
  --name disk.raw \
  --cache-file /data/disk.raw \
  --mountpoint /mnt/raw
```

### `--src oss`

Mount a remote raw file as a single file in the mountpoint. The implementation
uses `GeneralBackend`, which loads a Nydus `BackendConfigV2` JSON file. The
build enables local filesystem, OSS, S3, registry, and HTTP-proxy backends.

Required arguments:

- `--name`: remote object/blob identifier and mounted filename; it must still
  be valid as a single filename inside the mountpoint
- `--mountpoint`: FUSE mountpoint
- `--cfg`: backend config JSON
- `--cache-file`: writable local cache file path

Example:

```bash
mkdir -p /mnt/raw /var/cache/distill

cargo run --bin distill_fs -- mount \
  --src oss \
  --name rootfs.raw \
  --cfg /etc/distill/backend.json \
  --cache-file /var/cache/distill/rootfs.raw \
  --mountpoint /mnt/raw
```

### `--src nydus`

Mount a Nydus RAFS filesystem from a bootstrap file plus backend config.

Required arguments:

- `--name`: required by the CLI, but ignored by the Nydus mount logic
- `--mountpoint`: FUSE mountpoint
- `--bootstrap`: Nydus bootstrap path
- `--cfg`: backend config JSON

Optional but common:

- `--cache-dir`: writable directory for blob cache files

Example:

```bash
mkdir -p /mnt/nydus /var/cache/distill/blobs

cargo run --bin distill_fs -- mount \
  --src nydus \
  --name nydus-image \
  --bootstrap /images/bootstrap.rafs \
  --cfg /etc/distill/backend.json \
  --cache-dir /var/cache/distill/blobs \
  --mountpoint /mnt/nydus
```

#### Optional registry sources

For a Nydus mount with a registry backend, `SANDBOXD_PULL_CONFIG` may
point to the same read-only JSON file used by sandboxd. Each mount reads
the file once. Keep the original registry host, repository, credentials and
proxy settings in `--cfg`.

```json
{
  "repositories": ["origin.example/team/image"],
  "mirrors": {"origin.example": "https://cache.example"},
  "routes": {"origin.example/team/image": ["https://current.example", "https://previous.example"]},
  "ca": "/etc/pull/ca",
  "cert": "/etc/pull/cert",
  "key": "/etc/pull/key"
}
```

Use an explicit repository name without a tag or digest, HTTPS origins
without a trailing slash, a PEM CA bundle, a PEM certificate and a PKCS#8
private key. Supply just the current owner during normal operation. Add the
previous owner as the second route during a topology transition. Unconfigured
repositories, unreadable files, invalid credentials at load time and malformed
routes leave the original reader in place.

For blob sizes and byte ranges the reader tries the mirror, each distinct owner
in order and finally the original Nydus registry reader. Only the original
reader uses registry credentials, redirects and the configured registry proxy.
Optional endpoints use mutual TLS, receive the original Host header and must
return Docker-Content-Digest and Content-Length. GET also requires a matching
206 Content-Range. A miss or invalid response advances to the next source.
One failed mirror request or three consecutive owner errors pause that source
for five seconds. A 404 counts as a miss. When every source fails, the read
reports an error.

RAFS v5 wraps the registry reader directly. Native v6 retains Nydus filecache
and chunk validation via its HTTP backend. A mount with optional sources opens
one ephemeral listener on 127.0.0.1 in the same process. It accepts HEAD and
ranged GET for that mount's blob IDs under a random path. When using an
environment HTTP proxy, exclude 127.0.0.1 via NO_PROXY. If the listener cannot
start or the system would proxy loopback traffic, v6 keeps the original backend.

On a dedicated Linux host with FUSE privileges, Python 3.10+, OpenSSL and
nydus-image v2.4.0, exercise the source order and failures with local endpoints.

```bash
cargo build --locked --bin distill_fs
python3 tests/pull_sources.py --binary target/debug/distill_fs --nydus-image "$DISTILL_FS_NYDUS_IMAGE"
```

## Enabling Dedup

Dedup is optional for both raw and Nydus mounts. To enable it, configure both:

- `--chunk-db-dir`
- `--image-meta-dir`

When enabled:

- `ChunkDB` stores chunk payloads globally by checksum
- `IndexDB` stores per-image range metadata
- raw-image reads can fall back from cache/backend to chunk reuse
- Nydus reads can serve decompressed chunks from `ChunkDB` and asynchronously
  persist newly read chunks into it

Example with dedup enabled:

```bash
mkdir -p /mnt/raw /var/cache/distill /var/lib/distill/chunkdb /var/lib/distill/imagedb

cargo run --bin distill_fs -- mount \
  --src oss \
  --name rootfs.raw \
  --cfg /etc/distill/backend.json \
  --cache-file /var/cache/distill/rootfs.raw \
  --chunk-db-dir /var/lib/distill/chunkdb \
  --image-meta-dir /var/lib/distill/imagedb \
  --mountpoint /mnt/raw
```

## Local And Peer Chunk Serving

`serve-chunk` serves a local `ChunkDB` in two ways at the same time:

- TCP on `0.0.0.0:<listen-port>`
- Unix socket for same-host clients

If `--chunk-server-sock` is omitted, the Unix socket defaults to:

```text
<chunk_db_dir>/chunkserver.sock
```

Mount processes that use the same `chunk_db_dir` automatically default to that
socket path too.

The server admits complete requests independently of open connections.
Unix and TCP each allow eight active requests and up to 1,024 open sockets.
Idle pooled connections do not occupy request slots. A request keeps its
slot through the response, limiting queued payloads for slow readers.

### RAFS peer reads

With ChunkDB enabled, v5 and eligible v6 blobs share logical chunks by
digest and hash algorithm. Reads check recent data, ChunkDB and the local
blob cache before asking the local chunk server. A peer can serve the same
plaintext across formats without a blob range index. A v6 mount still needs
its authenticated digest table. Blobs without one keep the native read path.

A Unix socket GetChunk miss can fetch a whole chunk from a peer. The server
verifies the payload before replying. The mount serves the requested range
and queues bounded asynchronous backfill. TCP GetChunk stays local to avoid
forwarding loops. The wire format is unchanged. An older local server
returns a miss, so upgrade serve-chunk to enable logical peer reads.

The mount option `--rafs-peer-timeout-ms` defaults to 25 ms and is capped
by `--chunk-server-timeout-ms`. Set it to zero for fast local origins where
peer lookup costs more than reading the blob. This option only controls
logical reads. The existing v5 blob deduplication and prefetch path remains
available. On a miss, timeout, invalid reply or chunk over the 4 MiB wire
limit the mount continues with its usual backend. A timeout opens the
read client's circuit breaker independently of chunk registration.

For RAFS cache backfill, the local commit releases the writer without
waiting for a peer registration reply. One task on the existing runtime
coalesces up to 64 queued batches of digests. A full queue or shutdown can
drop an ownership hint. The local chunk stays available. With a shared
ChunkDB and index maintenance enabled, the server's startup scan and
periodic repair can publish missed owners. Explicit writes and GC keep
their synchronous index operations.

### Peer configuration

There are two peer-discovery modes:

- static peers via `--peer-addrs host:port,host:port`
- Redis discovery via `--peer-discovery redis://...`

If `--peer-discovery` is set, the current code expects it to be a Redis URL.
Other discovery schemes are rejected.

`--chunk-index-url` is separate from discovery. If configured, it enables a
Redis-backed chunk ownership index used by the peer client/chunk server.

Example:

```bash
mkdir -p /var/lib/distill/chunkdb

cargo run --bin distill_fs -- serve-chunk \
  --chunk-db-dir /var/lib/distill/chunkdb \
  --listen-port 9876 \
  --advertise-addr 10.0.0.11:9876 \
  --peer-discovery redis://10.0.0.20:6379/0 \
  --chunk-index-url redis://10.0.0.20:6379/1
```

Useful options:

- `--node-id`: explicit node identity; otherwise defaults to `$HOSTNAME` or
  `distill-fs-<pid>`
- `--chunk-index-ttl`: chunk ownership TTL in seconds, default `43200`
- `--tokio-worker-threads`: async runtime worker count, default `8`

## Garbage Collection

`gc-chunk` works on `ChunkDB` only.

Current GC behavior:

- delete chunks whose access time is older than 24 hours
- at 80% usage, evict the least recently used chunks in batches down to 70%. Run GC whenever `chunks.trim_pending` is set, even below 80%. A rejected backfill or interrupted trim leaves a request in the shared cache directory.
- preserve the original bytes of local raw files. Only invalidate ranges that a backing store can refill.
- reserve the last 10% of live-page capacity for maintenance. Optional backfill can be skipped. Explicit writes only evict if the minimum footprint of the distinct payloads fits the budget.
- on `MDB_MAP_FULL` for an admissible write to an empty ChunkDB, advance the transaction once and retry. If contiguous pages remain unavailable, check for long-lived readers and retry. Drain all users before replacing a persistently fragmented cache.
- retry smaller deletion batches on map exhaustion. If a single eviction still fails, release only the derived time index and rebuild it after reclamation. Run GC while `chunks.index_incomplete` is set. Each invocation checks up to 256 batches of 128 keys and persists progress across restarts. If the recovery transaction itself cannot commit, check for long-lived readers and retry GC before considering a drained cache replacement.

Run GC:

```bash
cargo run --bin distill_fs -- gc-chunk \
  --chunk-db-dir /var/lib/distill/chunkdb
```

Use a non-default local chunk server socket when needed:

```bash
cargo run --bin distill_fs -- gc-chunk \
  --chunk-db-dir /var/lib/distill/chunkdb \
  --chunk-server-sock /run/distill/custom-chunkserver.sock
```

Skip deletions:

```bash
cargo run --bin distill_fs -- gc-chunk \
  --chunk-db-dir /var/lib/distill/chunkdb \
  --dry-run
```

## ChunkDB Stats

`stats-chunk` prints lightweight JSON without a full chunk scan.

Example:

```bash
cargo run --bin distill_fs -- stats-chunk \
  --chunk-db-dir /var/lib/distill/chunkdb
```

Representative output:

```json
{
  "storage": {
    "total_size_bytes": 107374182400,
    "used_size_bytes": 52428800,
    "free_size_bytes": 107321753600,
    "usage_percent": "0.05"
  },
  "chunks": {
    "total_count": 1234
  },
  "access_time": {
    "oldest_epoch_secs": 1707500000,
    "newest_epoch_secs": 1707600000
  }
}
```

If the database has no access records yet, the access-time fields may be
`null`.

## Read Path Summary

### Raw images

1. Read through the FUSE file exposed at the mountpoint root.
2. If dedup metadata exists, try `ChunkDB` first for covered ranges.
3. If data is not available in `ChunkDB`, read from the cache/backend.
4. Queue background dedup work for touched 4 MiB chunks.
5. Once a chunk has been persisted to `ChunkDB`, the cache layer can invalidate
   that chunk and reclaim space by hole-punching the local cache file.

### Nydus images

With dedup enabled, RAFS v5 and eligible RAFS v6 blobs share decoded
chunks by digest. Reads check recent chunks and ChunkDB, then a verified
peer when configured and the range is unavailable locally. A miss reads
from the backend and queues the decoded chunk for ChunkDB. Only the
requested slice goes to FUSE.

Both versions use the same 4 MiB aligned backend reads for shared chunk
data, even without `--cache-dir`. Only the last block of a blob can be
shorter. A chunk or batch spanning blocks reuses any blocks already in
memory. Neighboring ChunkDB hits do not split or shorten a request.
Concurrent readers on one mount share each in-flight block download.
The mount retains up to 12 completed blocks (48 MiB) across all blobs
and up to 16 recent decoded chunks (8 MiB total).

Asynchronous backfill commits chunk data, access times and the LRU index
in one LMDB transaction per batch. A batch holds up to 64 chunks and
4 MiB of decoded data. A larger individual chunk is committed on its own.
The pending backfill budget remains 16 MiB per active writer slot.

RAFS v6 uses the Nydus blob device to resolve file offsets and authenticates
the ToC and digest table on first use. The Nydus codec decodes individual
chunks or batches on demand. Only the requested logical chunks enter
ChunkDB. Eligible blobs reuse only metadata in `rafs-v6/` and leave the
sparse data file unpopulated. Blobs without authenticated digests use
the native filecache alone.

Raw-image dedup uses fixed 4 MiB chunks.

## Backend Configuration

This project does not define its own remote-backend JSON schema. The `--cfg`
file for remote raw and Nydus modes is deserialized directly as Nydus
`BackendConfigV2`.

In practice this means:

- reuse the backend JSON format you already use with Nydus tooling
- the accepted fields depend on the backend type selected in that JSON
- the available backend types depend on which `nydus-storage` features were
  compiled into this binary

## Development

Common commands:

```bash
cargo fmt --all -- --check
cargo build --locked --bin distill_fs
cargo run --bin distill_fs -- --help
cargo test --locked
```

Redis integration tests are behind a feature flag:

```bash
DISTILL_FS_TEST_REDIS_URL=redis://127.0.0.1:6379/15 \
  cargo test --locked --features redis-integration-tests \
  redis_ -- --test-threads=1
```

The database number must be explicit and non-zero. The tests run `FLUSHDB`
before and after each case, so the URL must point at a disposable test
database.

### Privileged mount tests

The mount tests are ignored during the default test run. They require Linux,
`/dev/fuse`, permission to mount and unmount FUSE filesystems, and either
`fusermount3`, `fusermount`, or `umount`.

Run the raw-image mount test:

```bash
cargo test --locked --test mount raw_mount_reads_file -- --ignored
```

The Nydus tests use `nydus-image` v2.4.0 to build local RAFS v5 and v6
fixtures for direct reads, cache validation and real FUSE mounts.

```bash
DISTILL_FS_NYDUS_IMAGE=/path/to/nydus-image \
  cargo test --locked --test mount -- --ignored
```

These tests create all images, mountpoints, caches, and backend configuration
under temporary directories and clean them up after completion.

Additional benchmark binaries:

```bash
cargo run --bin chunkdb_bench -- --help
cargo run --bin peer_bench -- --help
```

## License

Apache-2.0

## ChunkDB capacity

`mount`, `serve-chunk`, `gc-chunk`, and `stats-chunk` accept `--chunk-db-size`, for example `--chunk-db-size 64GiB`. This sets the shared LMDB map capacity, including chunk and access-index pages; it is not a RAM reservation or a quota for all image caches. Use whole bytes or an integer followed by `B`, `KiB`, `MiB`, `GiB`, or `TiB`. Values must be at least 1 MiB, fit the addressable range, and align to the host page size.

Omitting the option preserves the default: 100 GiB for Linux production builds, 512 MiB for unit-test/non-Linux builds. Every process sharing a `--chunk-db-dir`, including statistics and GC, must receive the same capacity. The caller (such as sandboxd) owns this consistency; distill-fs does not coordinate or enforce capacity agreement. Resizing an existing database is unsupported. To change capacity, stop all users and select a new cache directory.

## GitHub CI and releases

Pull requests, pushes to `main`, version-tag pushes, and manual workflow runs execute the CI workflow. The `build` job uses the pinned Rust musl container pipeline for formatting checks, an optimized Linux/amd64 static build, unit/integration tests, and privileged raw/Nydus FUSE tests. The release profile strips symbols at build time, so tests exercise the stripped executable that is packaged. ELF checks reject dynamic dependencies, symbol tables, and debug sections; empty-root smoke tests verify the executable works without a host runtime. The job uploads the verified archive and checksums.

Only a push of a version tag triggers the `release` job, after the build and tests pass. Tags must use `vX.Y.Z` or `vX.Y.Z-rc.N`, match `Cargo.toml`, and reference a commit on `main`. Release candidates are published as prereleases. The release job downloads and verifies the exact tested archive; it does not rebuild the executable or overwrite existing release assets. PRs, branch pushes, and manual runs (including manual runs selecting a tag) never publish a GitHub Release.
