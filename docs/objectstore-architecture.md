# ObjectStore Architecture

This document describes the internal architecture of the objectstore backend.

## Overview

ObjectStore is a first-party object storage backend that provides durable caching with remote backing. It uses a segment-based storage model with checkpoint-based visibility.

## Architecture

```
ObjectStore
 ├── WAL/spool
 ├── segment writer
 ├── local catalog & remote entries/checkpoints
 ├── reader
 ├── compactor / GC
 └── remote backend
```

## Components

### 1. WAL/Spool

Local workspace for staging writes before remote publication.

**Location**: `dataDir/ingest/`

**Purpose**:
- Stage writes before remote upload
- Buffer small writes for batching
- Provide local visibility for recent writes

**Structure**:
```
dataDir/
└── ingest/
    ├── active/
    │   └── <shard>/
    │       └── <segment>.seg
    └── sealed/
        └── <shard>/
            └── <segment>.seg
```

### 2. Segment Writer

Writes staged payloads to local ingest segment files (`pkg/store/objectstore/writer.go`).

**Interface**:
```go
type segmentWriter interface {
    Write([]byte) (int, error)
    Seal() (string, int64, error)
    Abort() error
}
```

**Behavior**:
- Streams record bytes into a local ingest segment file
- Seals the segment and returns its path and byte length on commit
- Aborts and discards staged data if the write fails or is abandoned

### 3. Local Catalog, Remote Entries & Checkpoints

Tracks which keys are stored in local segments or remote objects.

**Local Catalog** (`dataDir/catalog/snapshot.json`):
- Persisted atomically via temp file + rename + `.state` clean marker (`pkg/store/objectstore/internal/catalog`).

**Remote Entry** (`entries/<shard>/<encodedKey>.json`):
- Authoritative per-key remote pointer published conditionally via `Backend.Upload` with `WithIfNotExists()` / `WithIfMatch(...)` CAS.

**Shard Checkpoint** (`checkpoints/<shard>/latest.json`):
- Per-shard snapshot of entries uploaded via `Backend.Upload` for fast shard-wide reads and recovery.

### 4. Reader

Reads data from local segments or remote storage via `*Store` methods (`GetStream`, `openCurrentLocalEntry`, `loadRemoteEntry`, `openRemoteEntry` in `store.go` and `reader.go`).

**Read Path**:
1. Check local catalog and open local segment file if present
2. On local miss, check remote entry (`entries/<shard>/<encodedKey>.json`)
3. Fall back to shard checkpoint (`checkpoints/<shard>/latest.json`)
4. Fall back to legacy manifest (`manifests/<shard>/<encodedKey>.json`) and load pages on demand when paged

### 5. Compactor & GC (Garbage Collector)

Reclaims unreachable remote objects and stale non-latest checkpoints via `*Store` methods (`Compact`, `CompactStale`, `Sweep`, `SweepStale` in `compactor.go` and `gc.go`; `Sweep` delegates to `Compact`).

**Signature**:
```go
func (s *Store) Compact(ctx context.Context, olderThan time.Duration) (SweepStats, error)
```

**Behavior**:
- Scans reachable references across local catalog, remote entries, checkpoints, legacy manifests, and active upload intents
- Deletes unreachable remote objects that have a terminal GC receipt and are older than the grace period
- Automatically uses `objectstore.BatchDeleter` when implemented by the `Backend` to bulk-delete payloads, GC receipts, and stale checkpoints

### 6. Remote Backend & Native Providers

Interfaces with remote object storage through the zero-dependency `objectstore.Backend` interface (plus the optional `objectstore.BatchDeleter` capability used automatically by `Store.Compact`).

**Core Interface** (`pkg/store/objectstore/backend.go`):
```go
type Backend interface {
    Get(ctx context.Context, name string) (io.ReadCloser, error)
    GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error)
    Upload(ctx context.Context, name string, r io.Reader, opts ...UploadOption) error
    Delete(ctx context.Context, name string) error
    Attributes(ctx context.Context, name string) (ObjectAttrs, error)
    Iter(ctx context.Context, prefix string, fn func(name string) error) error
    IsNotFound(err error) bool
    IsConditionNotMet(err error) bool
    Close() error
}

type BatchDeleter interface {
    DeleteBatch(ctx context.Context, names []string) (failed map[string]error, err error)
}
```

**Supported Native Provider Submodules**:
- `pkg/store/objectstore/s3` — AWS SDK for Go v2 (S3, MinIO, Cloudflare R2): native `If-None-Match`/`If-Match` CAS, single-shot `PutObject` w/ `Content-Length` & CRC32C vs pooled multipart, native `DeleteObjects` batch delete
- `pkg/store/objectstore/gcs` — `cloud.google.com/go/storage`: native `DoesNotExist`/`GenerationMatch` CAS, `ChunkSize=0` single-shot vs resumable upload, optional gRPC DirectPath, `ProjectionNoACL`, parallel `DeleteBatch`
- `pkg/store/objectstore/azure` — `azblob`: native ETag CAS, single-shot `Upload`/`UploadBuffer` vs parallel `UploadStream`, `ListBlobsFlat` (`MaxResults: 5000`), parallel `DeleteBatch`
- `pkg/store/objectstore/oss` — Alibaba Cloud OSS SDK v2: native `x-oss-forbid-overwrite`/`If-Match` CAS, single-shot `PutObject` vs parallel `oss.Uploader`, native `DeleteMultipleObjects`, CRC64-ECMA
- `pkg/store/objectstore/provider` — Build-tag-gated unified factory (`-tags=objectstore_s3`, `objectstore_gcs`, `objectstore_azure`, `objectstore_oss`, `objectstore_all`, plus always-available `mem`)
- `objectstore.NewMemBackend()` — Zero-dependency in-memory `Backend` + `BatchDeleter` for tests

## Data Flow

### Write Path

```
BeginSet()
    │
    ▼
Write to segment file (local)
    │
    ▼
Update catalog (local)
    │
    ▼
Close() → enqueue flush
    │
    ▼
Background: upload segment to remote
    │
    ▼
Background: update checkpoint (remote)
```

### Read Path

```
GetStream()
    │
    ▼
Check local catalog
    │
    ├── Local hit → read from local segment file
    │
    └── Local miss → load from remote
            │
            ├── Remote entry hit (entries/<shard>/<key>.json) → read segment/blob
            ├── Checkpoint hit (checkpoints/<shard>/latest.json) → read segment/blob
            └── Legacy manifest hit (manifests/<shard>/<key>.json) → read whole/paged blob
```

## Configuration

### Pack Threshold

```go
objectstore.WithPackThreshold(1 << 20) // 1 MiB
```

- **Small objects** (≤ threshold): Packed into shared shard segment objects
- **Large objects** (> threshold): Uploaded as direct remote blobs

### Page Size

```go
objectstore.WithPageSize(256 << 10) // 256 KiB
```

- Controls the read-block size for packed remote range reads (and page size for legacy paged manifests)
- Larger pages reduce remote range requests; smaller pages reduce over-read on short or sparse reads

### Block Cache

```go
objectstore.WithBlockCache(64 << 20) // 64 MiB
```

- In-process cache for packed remote reads
- Reduces remote fetches for hot data

### Checkpoint Cache

```go
objectstore.WithCheckpointCache(16 << 20) // 16 MiB
```

- In-process cache for decoded shard checkpoints
- Reduces metadata fetches

## Consistency

### Local State

- Catalog is atomically updated
- Segment files are append-only
- Flush is asynchronous but catalog updates are synchronous

### Remote State

- Checkpoint visibility may be delayed by TTL
- Concurrent writers use last-writer-wins
- External coordination required for same-key ordering

### Recovery

- On startup, local state is recovered from catalog
- Missing segments are repaired from remote
- Stale local generations are rejected

## Monitoring

### Key Metrics

- **Pending shards**: Number of shards with pending flushes
- **Flush latency**: Time to flush a shard
- **Compaction latency**: Time to compact segments
- **GC latency**: Time to collect garbage

### Logging

`objectstore.Store` logs via Go's standard library `*slog.Logger`:

```go
s.logger.Debug("objectstore compaction complete", "scanned", stats.Scanned, "reachable", stats.Reachable, "deleted", stats.Deleted, "failed", stats.Failed)
s.logger.Warn("objectstore flush failed", "err", err)
```
