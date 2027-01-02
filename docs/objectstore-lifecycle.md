# ObjectStore Lifecycle

This document describes the background flush lifecycle and shutdown behavior of the objectstore backend.

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    ObjectStore                           │
│                                                         │
│  ┌─────────┐    ┌─────────┐    ┌─────────────────┐     │
│  │ Catalog │    │ Segment │    │ Block/Page Cache │     │
│  └────┬────┘    └────┬────┘    └────────┬────────┘     │
│       │              │                  │               │
│       └──────────────┴──────────────────┘               │
│                      │                                  │
│                      ▼                                  │
│              ┌──────────────┐                           │
│              │ Flush Queue  │                           │
│              └──────┬───────┘                           │
│                     │                                   │
│                     ▼                                   │
│              ┌──────────────┐                           │
│              │ Remote Bucket│                           │
│              └──────────────┘                           │
└─────────────────────────────────────────────────────────┘
```

## Write Flow

1. **BeginSet**: Opens a local ingest segment writer (`openSegmentWriter`).
2. **Write**: Streams data to the local segment file.
3. **Close**: Seals the segment, publishes the local catalog entry (`publishLocalEntry`), and enqueues a flush.
4. **Background Flush**: Uploads segment/blob data to the remote backend and publishes the conditional remote entry and shard checkpoint.

## Flush Lifecycle

### Auto-Flush

When `autoFlush` is enabled (default), the store automatically schedules flushes:

```
Write completes
    │
    ▼
enqueueFlush(key)
    │
    ▼
scheduleFlushLocked()
    │
    ▼
flushPending() [debounced]
    │
    ├── Success → reset retry delay
    │
    └── Failure → increase retry delay, reschedule
```

### Flush Retry

On failure, the flush is rescheduled with exponential backoff:

- Minimum delay: 20ms
- Maximum delay: 1s
- Reset on success

### Pending Shards

Flushes are organized by shard for efficiency:

```go
type pendingFlushRecord struct {
    key   string
    entry localCatalogEntry
}
```

## Shutdown Behavior

### Close()

When `Close()` is called:

1. **Disable auto-flush**: Prevents new flushes from being scheduled.
2. **Final flush**: Attempts to flush all pending writes.
3. **Return**: Returns any error from the final flush.

```go
func (s *Store) Close() error {
    s.closeOnce.Do(func() {
        s.isClosed.Swap(true)
        s.autoFlush = false
        err := s.flushPending(context.Background())
        // ...
    })
    return s.closeErr
}
```

### Idempotency

`Close()` is safe to call multiple times. Only the first call performs the shutdown.

### In-Flight Writes

Writes that are in progress when `Close()` is called will complete normally. The final flush will attempt to upload their data.

## Recovery

On startup in `New()`, the store recovers local state:

1. **Catalog Recovery**: `openCatalog(...)` reads the local catalog snapshot (`dataDir/catalog/snapshot.json`).
2. **Segment Recovery**: `recoverLocalState()` sweeps orphaned local segments and populates `pendingShards` for unflushed catalog entries.
3. **Auto-Flush**: After `protectLiveUploadPlans()`, `New()` schedules flushes for any `pendingShards` if `autoFlush` is enabled.

```go
// In New():
// 1. cat, err := openCatalog(filepath.Join(dataDir, "catalog"))
// 2. store.recoverLocalState()        // sweeps orphan segments & populates pendingShards
// 3. store.protectLiveUploadPlans(...) // protects in-flight remote upload plans
// 4. if store.autoFlush && len(store.pendingShards) > 0 { store.scheduleFlushLocked() }
```

## Configuration

### WithDir

The `dataDir` is a local workspace for the store:

- Stores catalog state
- Stores flush spool data
- NOT a persistent local read-cache tier

If the pod restarts with an empty directory, already-flushed remote entries can still be served from the remote checkpoint/segment state.

### WithPrefix

Adds a prefix to all remote object paths:

```go
objectstore.WithPrefix("prod/api-cache")
```

### WithPackThreshold

Controls whether small objects are packed into shared segments:

- **Small objects** (≤ threshold): Packed into shared remote segment objects
- **Large objects** (> threshold): Uploaded as direct remote blobs

Recommended starting points:
- `512 KiB ~ 1 MiB` for objectstore-only tiers
- `1 MiB ~ 2 MiB` when FileStore is in front

## Monitoring

### Key Metrics

- `pendingShards`: Number of shards with pending flushes
- `flushRetryDelay`: Current retry delay
- `flushScheduled`: Whether a flush is currently scheduled

### Logging

Flush and compaction operations are logged via Go's standard library `*slog.Logger`:

```go
s.logger.Warn("objectstore flush failed", "err", err)
s.logger.Debug("objectstore compaction complete", "scanned", stats.Scanned, "reachable", stats.Reachable, "deleted", stats.Deleted, "failed", stats.Failed)
```
