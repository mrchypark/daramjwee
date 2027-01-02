# Daramjwee Google Cloud Storage Objectstore (Direct Submodule) Example

This example demonstrates how to configure `daramjwee` with ordered tiers
using the direct `pkg/store/objectstore/gcs` submodule (no build tags required;
for the build-tag-gated unified factory, see [`examples/file_objstore`](../file_objstore)):

- **Tier 0**: `fileStore`, using the local filesystem for fast access.
- **Tier 1**: `objectstore`, using Google Cloud Storage as a larger backing tier.

This setup is a practical pattern for an ordered-tier cache. Frequently accessed data resides on fast local disk, while less frequent data can be served from Google Cloud Storage and promoted back into tier 0.

It also illustrates an important `objectstore` rule:

- `FileStore` is the actual local filesystem cache tier.
- `objectstore.WithDir(...)` is only the backend's local workspace for ingest/catalog state.
- If tier 0 is wiped, tier 1 can still serve remote-flushed entries and repopulate tier 0 on demand.

If you want a fully local emulator-backed smoke test instead of real GCS,
use [`examples/file_objstore_gcs_vind`](../file_objstore_gcs_vind).

## Run

Create `config.json` in this directory first (see [GCS Configuration](#gcs-configuration-configjson) below), then run:

```bash
go run .
```

The example logs three scenarios:

1. first request misses both tiers
2. second request hits tier 0
3. tier 0 is deleted, then tier 1 serves the object and repopulates tier 0

## GCS Configuration (`config.json`)

Create a `config.json` file in this directory (none is checked in by default) to configure `pkg/store/objectstore/gcs.Config` (using Google Application Default Credentials, e.g. `GOOGLE_APPLICATION_CREDENTIALS` or `gcloud auth application-default login`).

```json
{
  "Bucket": "<YOUR_GCS_BUCKET>",
  "UseGRPC": false
}
```

## objectstore tuning used in the example

The example configures `objectstore` like this:

```go
objectstore.New(
    backend,
    logger,
    objectstore.WithDir("/tmp/.../workspace"),
    objectstore.WithPrefix("examples/file-objstore-provider"),
    objectstore.WithPackThreshold(1<<20), // 1 MiB
    objectstore.WithPageSize(256<<10),            // 256 KiB
    objectstore.WithBlockCache(64<<20),     // 64 MiB
    objectstore.WithCheckpointCache(16<<20), // 16 MiB
    objectstore.WithCheckpointTTL(2*time.Second),
)
```

Why these values:

- `WithPackThreshold(1<<20)`
  - good starting point for a `FileStore -> objectstore` layout
  - reduces object count while keeping larger objects on a direct path
- `WithPageSize(256<<10)`
  - reasonable default block size for packed remote reads
- `WithBlockCache(64<<20)`
  - helps repeated packed remote reads inside the same process
- `WithCheckpointCache(16<<20)`
  - caches decoded shard checkpoints for hot shards and avoids repeated `latest.json` GET/decode work
- `WithCheckpointTTL(2*time.Second)`
  - keeps checkpoint metadata reasonably fresh while still cutting remote metadata traffic
- `WithPrefix(...)`
  - keeps example objects in an isolated namespace
- `WithDir(...)`
  - gives `objectstore` a stable local workspace without pretending it is a regular cache tier

If you use `objectstore` without a `FileStore` in front of it, consider a lower packed threshold such as `512 KiB ~ 1 MiB` because remote reads become more directly user-facing.
