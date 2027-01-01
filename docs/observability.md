# Observability

daramjwee emits structured logs through Go's standard library `log/slog`. Pass a
configured `*slog.Logger` to `New` or `NewGroup` (or `nil` to discard logs) to
control verbosity and format:

```go
logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
    Level: slog.LevelDebug,
}))
cache, err := daramjwee.New(logger, /* stores and options */)
```

Operational logs cover tier hits and misses, background refresh/persist
scheduling and completion, queue rejection, and generation-invalidated writes.
Set `DJ_CACHE_DIAGNOSTICS=1` (or `DJ_REPRO_CACHE_STUCK=1`) for additional
generation and stream-lifecycle diagnostics while investigating a problem.

There is currently no public `MetricsCollector` interface and no built-in
Prometheus/StatsD exporter. Derive metrics from structured logs or instrument
the calling application until a measured need justifies a stable metrics API.
