# Ordered `FileStore -> objectstore` (Build-Tag Provider Factory) Example

This example shows a practical ordered-tier deployment using the build-tag-gated
`pkg/store/objectstore/provider` factory:

- **tier 0**: `FileStore`
- **tier 1**: `objectstore` backed by any driver enabled at build time (`gcs`, `s3`, `azure`, `oss`, or the always-available `mem` driver)

It demonstrates the main intended split of responsibilities:

- `FileStore` is the user-visible local filesystem cache tier.
- `objectstore` is the larger remote backing tier.
- `objectstore.WithDir(...)` is a local workspace for ingest/catalog state, not a replacement for `FileStore`.

If you want a fully local emulator-backed smoke test instead of real GCS,
use [`examples/file_objstore_gcs_vind`](../file_objstore_gcs_vind).

## Why this layout is useful

This is the recommended starting point when you want:

- fast local disk hits after the first request
- a larger durable remote backing store
- a cache that can still serve remote-flushed entries after tier 0 is wiped

In this example:

1. First request misses both tiers and fetches from origin.
2. The response is published into tier 0 and flushed toward tier 1.
3. Second request hits tier 0 directly.
4. The example then deletes tier 0 to simulate a restart or cache loss.
5. The next request hits tier 1 (`objectstore`) and repopulates tier 0.

## Run

Create a `config.json` in this directory (none is checked in by default), then run with the matching `-tags` flag for your chosen driver:

```bash
go run -tags=objectstore_gcs .
# or: go run -tags=objectstore_s3 .
# or: go run -tags=objectstore_all .
# or for an in-memory smoke run (no build tag needed): go run .
```

If you omit the required `-tags` flag for a cloud driver, the binary still compiles and `provider.Open(...)` exits with an explicit error telling you which `-tags=objectstore_<driver>` flag to pass. For `"driver": "gcs"`, authentication uses Google Application Default Credentials (`GOOGLE_APPLICATION_CREDENTIALS` or `gcloud auth application-default login`).

## Configuration

This example uses `pkg/store/objectstore/provider.Config` in JSON format:

```json
{
  "driver": "gcs",
  "bucket": "<YOUR_GCS_BUCKET>"
}
```

Or for S3 / S3-compatible storage:

```json
{
  "driver": "s3",
  "bucket": "<YOUR_S3_BUCKET>",
  "region": "us-east-1",
  "endpoint": "http://127.0.0.1:4566",
  "access_key": "test",
  "secret_key": "test",
  "use_path_style": true
}
```

Replace the placeholders before running.

## objectstore tuning used here

The example uses these `objectstore` options:

```go
objectstore.New(
    backend,
    logger,
    objectstore.WithDir("/tmp/.../workspace"),
    objectstore.WithPrefix("examples/file-objstore"),
    objectstore.WithPackThreshold(1<<20), // 1 MiB
    objectstore.WithPageSize(256<<10),            // 256 KiB
    objectstore.WithBlockCache(64<<20),     // 64 MiB
    objectstore.WithCheckpointCache(16<<20), // 16 MiB
    objectstore.WithCheckpointTTL(2*time.Second),
)
```

What they mean:

- `WithDir(...)`
  - local workspace for ingest and catalog state
  - not a local `FileStore` replacement
- `WithPrefix(...)`
  - isolates this example's remote objects under one bucket namespace
- `WithPackThreshold(1<<20)`
  - packs objects up to 1 MiB into shared remote segments
  - larger objects use direct remote blobs
- `WithPageSize(256<<10)`
  - packed remote reads use 256 KiB blocks
- `WithBlockCache(64<<20)`
  - repeated packed remote reads are cached in process memory
- `WithCheckpointCache(16<<20)`
  - hot shard checkpoint metadata stays in memory, so repeated remote hits do not re-fetch and re-decode `latest.json` every time
- `WithCheckpointTTL(2*time.Second)`
  - keeps checkpoint metadata fresh enough for distributed writers while still reducing metadata traffic

## When to use a different layout

If you want a simpler setup with no local file tier:

```go
daramjwee.WithTiers(
    objectstore.New(...),
)
```

That still allows remote cache hits, but it does **not** behave like a persistent local filesystem cache. The first remote hit after a cold start will be served directly from `objectstore` rather than from `FileStore`.
