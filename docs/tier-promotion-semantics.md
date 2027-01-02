# Tier Promotion Semantics

This document defines the visibility semantics for tier promotion in daramjwee.

## Core Invariant

> **A value may be promoted into a higher tier only if the generation observed when the value was retrieved is still current at promotion commit time.**

## Promotion Three-Phase Model

### Overview

Every tier promotion follows three distinct phases:

```
Phase 1: Read Visibility
    │
    ▼
Phase 2: Promotion Eligibility
    │
    ▼
Phase 3: Promotion Commit
```

### Phase 1: Read Visibility

Data is read from a lower tier or origin. The reader captures the current generation at this point.

```
Read(key) from Tier N
  │
  ├── value, metadata
  ├── observedGeneration = currentGeneration(key)
  │
  └── return (value, observedGeneration)
```

**Key Points**:
- Generation is captured at read time, not at promotion time
- This snapshot is used later to validate eligibility

### Phase 2: Promotion Eligibility

Before promotion can proceed, eligibility is checked:

```
Eligible(value, observedGeneration)
  │
  ├── Check: no active delete (activeDeletes == 0)
  ├── Check: observedGeneration == currentGeneration
  │
  └── return eligible (true/false)
```

**Key Points**:
- If generation has changed (e.g., due to Delete), promotion is NOT eligible
- If there's an active delete, promotion is NOT eligible
- This check happens BEFORE any write begins

### Phase 3: Promotion Commit

If eligible, the value is atomically published to the higher tier:

```
Commit(value)
  │
  ├── Write to higher tier
  ├── Advance generation
  │
  └── visible to future readers
```

**Key Points**:
- Commit is atomic
- Generation is advanced after successful commit
- If commit fails, generation is NOT advanced

## Implementation in Code

### Write Coordinator

```go
func (c *writeCoordinator) reserveWithFill(ctx context.Context, expected uint64, fill *topFillSink) (uint64, error) {
    c.stateMu.Lock()
    defer c.stateMu.Unlock()
    
    // Phase 2: Eligibility check
    if c.activeDeletes > 0 || c.fillPreemptions > 0 {
        return 0, ErrTopWriteInvalidated
    }
    if c.latestGenerationLocked() != expected {
        return 0, ErrTopWriteInvalidated
    }
    
    // Phase 3: Reserve generation
    generation := c.reserveGenerationLocked()
    // ...
}
```

### Cache Read Path

```go
func (c *DaramjweeCache) Get(ctx context.Context, key string, req GetRequest, fetcher Fetcher) (*GetResponse, error) {
    // Tier-0 fast path uses non-creating snapshotGeneration(key).
    // Slow path captures generation and transfers ownership to ReadSession,
    // which releases it in ReadSession.Finish() when the caller closes the stream.
    topGenerationAtStart := c.currentTopWriteGeneration(key)
    session := newReadSession(nil, cancel, topGenerationAtStart)

    // ... lookup lower tiers ...

    // Phase 2 & 3: handleLowerTierHit -> planLowerTierHit -> executeLowerTierPlan
    // (which calls promotePositiveLowerTierHit for fresh positive hits).
    return c.handleLowerTierHit(ctx, setupCtx, key, tierIndex, src, meta, session, req, fetcher), nil
}
```

## Concurrency Scenarios

### Scenario 1: Delete During Promotion

```
Time    Goroutine A (Get)         Goroutine B (Delete)
─────   ─────────────────────     ──────────────────────
T1      Get(X) starts
T2      Capture generation=5      [Phase 1: Read Visibility]
T3      Read from Tier 1
T4                                Delete(X) starts (activeDeletes++, preempts active fill)
T5                                Delete Tier 1 & Tier 0
T6                                finishDelete(true): generation → 6
T7      Attempt promotion         [Phase 2: Eligibility]
T8      Check: activeDeletes > 0 or gen 5 != 6
T9      Discard promotion
T10     Return data to caller
```

**Result**: Data is returned to caller, but promotion is discarded. The deleted key stays deleted.

### Scenario 2: Delete During Fill

```
Time    Goroutine A (Get)         Goroutine B (Delete)
─────   ─────────────────────     ──────────────────────
T1      Get(X) starts
T2      Capture generation=5      [Phase 1: Read Visibility]
T3      Miss all tiers
T4      Fetch from origin
T5                                Delete(X) starts (activeDeletes++, preempts active fill)
T6                                Delete tiers; finishDelete(true): generation → 6
T7      Fetch completes
T8      Attempt publish           [Phase 2: Eligibility]
T9      Check: activeDeletes > 0 or gen 5 != 6
T10     Discard publish
```

**Result**: Origin data is not published after delete.

### Scenario 3: Concurrent Promotions

```
Time    Goroutine A (Get)         Goroutine B (Get)
─────   ─────────────────────     ──────────────────────
T1      Get(X) starts             Get(X) starts
T2      Capture generation=5      Capture generation=5    [Phase 1]
T3      Read from Tier 1          Read from Tier 1
T4      Attempt promotion         Attempt promotion       [Phase 2]
T5      Reserve/begin fill        Fail fast (activeFill != nil or tryAcquireWrite fails)
T6      (Staging: reserve gen 6;  Return ErrTopWriteInvalidated (no blocking wait)
         non-staging: tryAcquire) Discard promotion, stream directly to caller
T7      Commit promotion                                  [Phase 3]
T8      generation → 6
```

**Result**: Only one promotion succeeds; competing promotions fail fast without blocking on a write lease.

### Scenario 4: Cache Writer Setup Failure

```
Time    Goroutine A (Get)
─────   ─────────────────────
T1      Get(X) starts
T2      Capture generation=5
T3      Miss all tiers
T4      Fetch from origin → SUCCESS(data)
T5      Acquire cache writer → ERROR
T6      Log warning
T7      Return data to caller (non-fatal)
```

**Result**: Caller receives data, cache is not populated.

## Guarantees

1. **No Partial Visibility**: A key is never visible with partially written data.

2. **No Resurrection**: A deleted key cannot be resurrected by a concurrent promotion.

3. **No Double Promotion**: Only one promotion can succeed for a given generation.

4. **Setup Failure Preserves Data**: If promotion cannot acquire a writer, the
   caller receives the requested data directly.

5. **Streaming Failure is Reported**: A write or finalization failure after
   streaming starts is returned to the caller and the partial fill is aborted.

## Testing

The following test scenarios verify promotion semantics:

1. **Concurrent Get and Delete**: Verify that Delete prevents promotion.
2. **Concurrent Promotions**: Verify that only one promotion succeeds.
3. **Stale Lower-Tier Hits**: Verify that stale lower-tier hits are served directly without read-time promotion, schedule a background refresh, and only promote the fallback copy to tier 0 if the origin returns `ErrNotModified`.
4. **Generation Mismatch**: Verify that mismatched generations cause promotion failure.
5. **Cache Writer Setup Failure**: Verify that writer acquisition failure falls
   back to the source body, while streaming write failure is reported.
6. **Delete During Fill**: Verify that delete during origin fetch prevents publish.
