package memstore

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/mrchypark/daramjwee"
)

// maxPoolBufferSize is the largest buffer capacity that is returned to the
// pool. Larger buffers would pin large temporary allocations in memory.
const maxPoolBufferSize = 1 << 20 // 1 MiB

var (
	bufferPool = sync.Pool{
		New: func() any {
			return new(bytes.Buffer)
		},
	}
)

// entry holds the value and metadata for a single cache item.
type entry struct {
	value    []byte
	metadata *daramjwee.Metadata
}

// MemStore is a thread-safe, in-memory implementation of the daramjwee.Store interface.
type MemStore struct {
	mu          sync.RWMutex
	policyMu    sync.Mutex
	data        map[string]entry
	capacity    int64 // Capacity in bytes
	currentSize int64 // Current total size of stored items in bytes
	policy      daramjwee.EvictionPolicy
}

// New creates a new, empty in-memory store with a given capacity and eviction policy.
// If capacity is 0 or less, the store has no limit.
// If policy is nil, a no-op policy is used (no eviction).
func New(capacity int64, policy daramjwee.EvictionPolicy) *MemStore {
	if policy == nil {
		policy = daramjwee.NewNullEvictionPolicy()
	}
	return &MemStore{
		data:     make(map[string]entry),
		capacity: capacity,
		policy:   policy,
	}
}

var _ daramjwee.StagingStore = (*MemStore)(nil)

// byteReadCloser is a lightweight io.ReadCloser that wraps a byte slice directly,
// avoiding the allocations of bytes.NewReader + io.NopCloser.
type byteReadCloser struct {
	data   []byte
	pos    int
	closed bool
}

func (b *byteReadCloser) Read(p []byte) (int, error) {
	if b.closed || b.pos >= len(b.data) {
		return 0, io.EOF
	}
	n := copy(p, b.data[b.pos:])
	b.pos += n
	if b.pos >= len(b.data) {
		return n, io.EOF
	}
	return n, nil
}

func (b *byteReadCloser) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	b.data = nil
	b.pos = 0
	return nil
}

// GetStream retrieves an object as a stream from the in-memory map.
func (ms *MemStore) GetStream(ctx context.Context, key string) (io.ReadCloser, *daramjwee.Metadata, error) {
	ms.mu.RLock()
	e, ok := ms.data[key]
	ms.mu.RUnlock()

	if !ok {
		return nil, nil, daramjwee.ErrNotFound
	}

	// Notify the policy that this key was accessed. Policy mutations use a
	// dedicated lock so concurrent map readers never contend with touches.
	ms.policyMu.Lock()
	ms.policy.Touch(key)
	ms.policyMu.Unlock()

	return &byteReadCloser{data: e.value}, daramjwee.CloneMetadata(e.metadata), nil
}

// BeginSet returns a writer that streams data into an in-memory buffer.
// When the writer is closed, the buffered data is committed to the main map.
func (ms *MemStore) BeginSet(ctx context.Context, key string, metadata *daramjwee.Metadata) (daramjwee.WriteSink, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("memstore: begin set: %w", err)
	}
	return ms.beginSet(key, metadata), nil
}

func (ms *MemStore) BeginStagedSet(ctx context.Context, key string, metadata *daramjwee.Metadata) (daramjwee.StagedWriteSink, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("memstore: begin staged set: %w", err)
	}
	return ms.beginSet(key, metadata), nil
}

func (ms *MemStore) beginSet(key string, metadata *daramjwee.Metadata) *memStoreSink {
	buf, _ := bufferPool.Get().(*bytes.Buffer)
	buf.Reset()
	return &memStoreSink{
		ms:       ms,
		key:      key,
		metadata: metadata,
		buf:      buf,
	}
}

// Delete removes an object from the in-memory map.
func (ms *MemStore) Delete(ctx context.Context, key string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	if e, ok := ms.data[key]; ok {
		size := int64(len(e.value))
		ms.currentSize -= size

		delete(ms.data, key)
		// Notify the policy that this key was removed.
		ms.policyMu.Lock()
		ms.policy.Remove(key)
		ms.policyMu.Unlock()
	}

	return nil
}

// Stat retrieves metadata for an object from the in-memory map.
func (ms *MemStore) Stat(ctx context.Context, key string) (*daramjwee.Metadata, error) {
	ms.mu.RLock()
	e, ok := ms.data[key]
	ms.mu.RUnlock()

	if !ok {
		return nil, daramjwee.ErrNotFound
	}

	// Access via Stat should also be considered a "touch".
	// Policy mutations use a dedicated lock so map readers never contend.
	ms.policyMu.Lock()
	ms.policy.Touch(key)
	ms.policyMu.Unlock()

	return daramjwee.CloneMetadata(e.metadata), nil
}

// memStoreSink is a helper type that satisfies the daramjwee.WriteSink interface.
type memStoreSink struct {
	mu       sync.Mutex
	ms       *MemStore
	key      string
	metadata *daramjwee.Metadata
	buf      *bytes.Buffer
	done     bool
}

// Write writes the provided data to the internal buffer.
func (w *memStoreSink) Write(p []byte) (n int, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return 0, io.ErrClosedPipe
	}
	return w.buf.Write(p)
}

// Close is called when the write operation is complete.
// It commits the buffered data to the MemStore and handles eviction if capacity is exceeded.
func (w *memStoreSink) Close() error {
	return w.Commit(context.Background())
}

func (w *memStoreSink) Commit(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return nil
	}
	if err := ctx.Err(); err != nil {
		w.done = true
		w.release()
		return fmt.Errorf("memstore: commit: %w", err)
	}

	// Large payloads are never returned to the pool, so transfer ownership
	// of the buffer slice instead of cloning the full payload again.
	var finalData []byte
	if w.buf.Cap() > maxPoolBufferSize {
		finalData = w.buf.Bytes()
		w.buf = nil
	} else {
		finalData = bytes.Clone(w.buf.Bytes())
	}
	newItemSize := int64(len(finalData))
	storedMeta := daramjwee.CloneMetadata(w.metadata)
	if storedMeta == nil {
		storedMeta = &daramjwee.Metadata{}
	}
	newEntry := entry{
		value:    finalData,
		metadata: storedMeta,
	}

	ms := w.ms
	ms.mu.Lock()
	defer w.release()
	defer ms.mu.Unlock()
	if err := ctx.Err(); err != nil {
		w.done = true
		return fmt.Errorf("memstore: commit: %w", err)
	}
	w.done = true

	// If the item already exists, subtract its old size from currentSize.
	if oldEntry, ok := ms.data[w.key]; ok {
		ms.currentSize -= int64(len(oldEntry.value))
		delete(ms.data, w.key)
		ms.policyMu.Lock()
		ms.policy.Remove(w.key)
		ms.policyMu.Unlock()
	}

	// If a single item exceeds total capacity, skip storing it instead of
	// evicting the entire cache and then self-evicting the new item.
	if ms.capacity > 0 && newItemSize > ms.capacity {
		return nil
	}

	ms.data[w.key] = newEntry
	// Add the new item's size to currentSize.
	ms.currentSize += newItemSize

	// Policy mutations use a dedicated lock, serialized consistently
	// (map lock before policy lock) across all call sites.
	ms.policyMu.Lock()
	ms.policy.Add(w.key, newItemSize)

	// Eviction logic: if capacity is positive and exceeded, evict items.
	if ms.capacity > 0 {
		skippedSelf := false
		for ms.currentSize > ms.capacity {
			keysToEvict := ms.policy.Evict()
			if len(keysToEvict) == 0 {
				// No more candidates for eviction, break to prevent infinite loop.
				break
			}

			previouslySkipped := skippedSelf
			var actuallyEvicted bool
			var sawSelf bool
			for _, keyToEvict := range keysToEvict {
				if keyToEvict == w.key {
					sawSelf = true
					skippedSelf = true
					continue
				}
				if entryToEvict, ok := ms.data[keyToEvict]; ok {
					ms.currentSize -= int64(len(entryToEvict.value))
					delete(ms.data, keyToEvict)
					ms.policy.Remove(keyToEvict)
					actuallyEvicted = true
				}
			}

			if !actuallyEvicted && (!sawSelf || previouslySkipped || len(ms.data) <= 1) {
				// If the policy made no progress (non-existent keys or repeated self-evict), break.
				break
			}
		}
		if skippedSelf {
			if _, ok := ms.data[w.key]; ok {
				ms.policy.Add(w.key, newItemSize)
			}
		}
	}
	ms.policyMu.Unlock()

	return nil
}

func (w *memStoreSink) Abort() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return nil
	}
	w.done = true
	w.buf.Reset()
	w.release()
	return nil
}

func (w *memStoreSink) release() {
	if w.buf != nil {
		// Only return small buffers to the pool to prevent large temporary
		// allocations from holding memory indefinitely.
		if w.buf.Cap() <= maxPoolBufferSize {
			w.buf.Reset()
			bufferPool.Put(w.buf)
		}
		w.buf = nil
	}
	w.ms = nil
	w.key = ""
	w.metadata = nil
}
