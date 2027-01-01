package memstore

import (
	"context"
	"io"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mrchypark/daramjwee"
	"github.com/mrchypark/daramjwee/pkg/store/storetest"
)

func TestMemStore_WriteSinkConformance(t *testing.T) {
	storetest.RunWriteSinkConformance(t, func(t *testing.T) daramjwee.Store {
		t.Helper()
		return New(0, nil)
	})
}

// mockPolicy is a mock implementation of EvictionPolicy for testing purposes.
type mockPolicy struct {
	mu          sync.Mutex
	touched     []string
	added       map[string]int64
	removed     []string
	keysToEvict []string
}

// newMockPolicy creates a new mockPolicy.
func newMockPolicy() *mockPolicy {
	return &mockPolicy{
		added: make(map[string]int64),
	}
}

// Touch records the touched key.
func (m *mockPolicy) Touch(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.touched = append(m.touched, key)
}

// Add records the added key and its size.
func (m *mockPolicy) Add(key string, size int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.added[key] = size
}

// Remove records the removed key.
func (m *mockPolicy) Remove(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.removed = append(m.removed, key)
}

// Evict returns a predefined key to evict.
func (m *mockPolicy) Evict() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.keysToEvict) == 0 {
		return nil
	}
	key := m.keysToEvict[0]
	m.keysToEvict = m.keysToEvict[1:]
	return []string{key}
}

// setKeysToEvict sets the keys that the Evict method should return.
func (m *mockPolicy) setKeysToEvict(keys ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.keysToEvict = keys
}

// clear resets the recorded calls.
func (m *mockPolicy) clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.touched = nil
	m.added = make(map[string]int64)
	m.removed = nil
	m.keysToEvict = nil
}

// TestMemStore_SetAndGetStream tests the basic happy path for setting and getting data.
func TestMemStore_SetAndGetStream(t *testing.T) {
	ctx := context.Background()
	store := New(0, nil) // No capacity limit
	key := "test-key"
	etag := "v1"
	content := "hello world"

	// Set data
	writer, err := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: etag})
	require.NoError(t, err)
	_, err = writer.Write([]byte(content))
	require.NoError(t, err)
	err = writer.Close()
	require.NoError(t, err)

	// Get data
	reader, meta, err := store.GetStream(ctx, key)
	require.NoError(t, err)
	require.NotNil(t, reader)
	require.NotNil(t, meta)
	defer reader.Close()

	// Verify content and metadata
	readBytes, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Equal(t, content, string(readBytes))
	assert.Equal(t, etag, meta.CacheTag)
}

func TestMemStore_CanceledStagedCommitIsTerminal(t *testing.T) {
	ctx := context.Background()
	store := New(0, nil)

	writer, err := store.BeginStagedSet(ctx, "staged-cancel", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = writer.Write([]byte("partial"))
	require.NoError(t, err)

	commitCtx, cancel := context.WithCancel(ctx)
	cancel()
	err = writer.Commit(commitCtx)
	require.ErrorIs(t, err, context.Canceled)
	require.Contains(t, err.Error(), "memstore: commit")
	require.NoError(t, writer.Commit(ctx))

	_, _, err = store.GetStream(ctx, "staged-cancel")
	require.ErrorIs(t, err, daramjwee.ErrNotFound)
}

func TestMemStore_BeginStagedSetAcceptsNilContext(t *testing.T) {
	store := New(0, nil)

	writer, err := store.BeginStagedSet(context.Background(), "nil-context", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = writer.Write([]byte("value"))
	require.NoError(t, err)
	require.NoError(t, writer.Commit(context.Background()))

	reader, meta, err := store.GetStream(context.Background(), "nil-context")
	require.NoError(t, err)
	defer reader.Close()
	body, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Equal(t, "value", string(body))
	assert.Equal(t, "v1", meta.CacheTag)
}

func TestMemStore_BeginSetRejectsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	store := New(0, nil)

	writer, err := store.BeginSet(ctx, "canceled-begin", &daramjwee.Metadata{CacheTag: "v1"})
	require.Nil(t, writer)
	require.ErrorIs(t, err, context.Canceled)
	require.Contains(t, err.Error(), "memstore: begin set")
}

// TestMemStore_Get_NotFound tests getting a non-existent key.
func TestMemStore_Get_NotFound(t *testing.T) {
	ctx := context.Background()
	store := New(0, nil)

	_, _, err := store.GetStream(ctx, "non-existent-key")
	assert.ErrorIs(t, err, daramjwee.ErrNotFound, "Expected ErrNotFound for a non-existent key")
}

// TestMemStore_Stat tests retrieving metadata for an object.
func TestMemStore_Stat(t *testing.T) {
	ctx := context.Background()
	policy := newMockPolicy()
	store := New(0, policy)
	key := "stat-key"
	etag := "etag-for-stat"

	// Stat non-existent key
	_, err := store.Stat(ctx, "non-existent-key")
	assert.ErrorIs(t, err, daramjwee.ErrNotFound)

	// Set data
	writer, _ := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: etag})
	writer.Write([]byte("data"))
	writer.Close()

	// Stat existing key
	meta, err := store.Stat(ctx, key)
	require.NoError(t, err)
	require.NotNil(t, meta)
	assert.Equal(t, etag, meta.CacheTag)

	// Verify policy was touched
	assert.Contains(t, policy.touched, key, "Stat should touch the policy")
}

// TestMemStore_Delete tests object deletion.
func TestMemStore_Delete(t *testing.T) {
	ctx := context.Background()
	policy := newMockPolicy()
	store := New(100, policy) // Capacity to check size updates
	key := "delete-key"
	content := "some data"

	// Set data
	writer, _ := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: "v1"})
	writer.Write([]byte(content))
	writer.Close()

	initialSize := store.currentSize
	assert.Equal(t, int64(len(content)), initialSize)
	assert.Contains(t, policy.added, key)

	// Delete the object
	err := store.Delete(ctx, key)
	require.NoError(t, err)

	// Verify it's gone
	_, _, err = store.GetStream(ctx, key)
	assert.ErrorIs(t, err, daramjwee.ErrNotFound)
	assert.Equal(t, int64(0), store.currentSize, "currentSize should be updated after delete")
	assert.Contains(t, policy.removed, key, "Delete should notify the policy")

	// 4. Delete non-existent key (should not error)
	err = store.Delete(ctx, key)
	assert.NoError(t, err, "Deleting a non-existent key should not return an error")
}

// TestMemStore_Overwrite tests overwriting an existing key.
func TestMemStore_Overwrite(t *testing.T) {
	ctx := context.Background()
	store := New(100, nil)
	key := "overwrite-key"

	// 1. Write initial version
	writer1, _ := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: "v1"})
	writer1.Write([]byte("version 1"))
	writer1.Close()
	assert.Equal(t, int64(len("version 1")), store.currentSize)

	// 2. Write new version
	newContent := "this is version 2"
	writer2, _ := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: "v2"})
	writer2.Write([]byte(newContent))
	writer2.Close()

	// 3. Verify new version is stored correctly
	assert.Equal(t, int64(len(newContent)), store.currentSize, "currentSize should be updated after overwrite")

	reader, meta, err := store.GetStream(ctx, key)
	require.NoError(t, err)
	defer reader.Close()
	readBytes, _ := io.ReadAll(reader)

	assert.Equal(t, "v2", meta.CacheTag)
	assert.Equal(t, newContent, string(readBytes))
}

// TestMemStore_Eviction tests that eviction is triggered when capacity is exceeded.
func TestMemStore_Eviction(t *testing.T) {
	ctx := context.Background()
	policy := newMockPolicy()
	store := New(20, policy) // Capacity of 20 bytes

	// 1. Set up eviction target
	policy.setKeysToEvict("key1")

	// 2. Add first item (10 bytes)
	writer1, _ := store.BeginSet(ctx, "key1", &daramjwee.Metadata{CacheTag: "v1"})
	writer1.Write([]byte("0123456789"))
	writer1.Close()
	assert.Equal(t, int64(10), store.currentSize)
	_, _, err := store.GetStream(ctx, "key1")
	require.NoError(t, err, "key1 should exist before eviction")

	// 3. Add second item (15 bytes), which exceeds capacity (10 + 15 > 20)
	writer2, _ := store.BeginSet(ctx, "key2", &daramjwee.Metadata{CacheTag: "v2"})
	writer2.Write([]byte("0123456789ABCDE"))
	err = writer2.Close() // Eviction happens here
	require.NoError(t, err)

	// 4. Verify state after eviction
	assert.Equal(t, int64(15), store.currentSize, "currentSize should be size of key2 after eviction")
	_, _, err = store.GetStream(ctx, "key1")
	assert.ErrorIs(t, err, daramjwee.ErrNotFound, "key1 should be evicted")
	_, _, err = store.GetStream(ctx, "key2")
	assert.NoError(t, err, "key2 should remain after eviction")
}

// TestMemStore_PolicyIntegration tests that all policy methods are called correctly.
func TestMemStore_PolicyIntegration(t *testing.T) {
	ctx := context.Background()
	policy := newMockPolicy()
	store := New(10, policy)
	key1, key2 := "key1", "key2"

	// 1. Add key1
	writer1, _ := store.BeginSet(ctx, key1, &daramjwee.Metadata{CacheTag: "v1"})
	writer1.Write([]byte("data1"))
	writer1.Close()
	assert.Contains(t, policy.added, key1, "Add should be called for key1")
	assert.Equal(t, int64(5), policy.added[key1])

	// 2. Get key1
	reader, _, _ := store.GetStream(ctx, key1)
	reader.Close()
	assert.Contains(t, policy.touched, key1, "GetStream should call Touch")
	policy.clear() // Reset for next check

	// 3. Stat key1
	store.Stat(ctx, key1)
	assert.Contains(t, policy.touched, key1, "Stat should call Touch")
	policy.clear()

	// 4. Delete key1
	store.Delete(ctx, key1)
	assert.Contains(t, policy.removed, key1, "Delete should call Remove")

	// 5. Eviction (via Add)
	policy.setKeysToEvict(key2)
	writer2, _ := store.BeginSet(ctx, key2, &daramjwee.Metadata{CacheTag: "v2"})
	writer2.Write([]byte("data2"))
	writer2.Close() // Add key2

	writer3, _ := store.BeginSet(ctx, "key3", &daramjwee.Metadata{CacheTag: "v3"})
	writer3.Write([]byte("data3-long")) // Exceeds capacity
	writer3.Close()

	_, _, err := store.GetStream(ctx, key2)
	assert.ErrorIs(t, err, daramjwee.ErrNotFound, "key2 should have been evicted")
}

// TestMemStore_Concurrency tests thread-safety of the store.
func TestMemStore_Concurrency(t *testing.T) {
	ctx := context.Background()
	store := New(0, nil)
	wg := sync.WaitGroup{}
	numGoroutines := 100

	// Run concurrent Set and Get operations
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := "key"
			content := "content"

			// Perform a write
			writer, err := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: "v1"})
			if assert.NoError(t, err) {
				_, err = writer.Write([]byte(content))
				if assert.NoError(t, err) {
					err = writer.Close()
					assert.NoError(t, err)
				}
			}

			// Perform a read
			reader, meta, err := store.GetStream(ctx, key)
			if assert.NoError(t, err) {
				assert.Equal(t, "v1", meta.CacheTag)
				_, err := io.ReadAll(reader)
				assert.NoError(t, err)
				reader.Close()
			}
		}(i)
	}

	wg.Wait()
}

// TestMemStore_Parallel tests different methods in parallel to catch race conditions.
func TestMemStore_Parallel(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := New(1024, newMockPolicy())

	// Pre-populate with some data
	keys := []string{"keyA", "keyB", "keyC", "keyD"}
	for _, key := range keys {
		writer, _ := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: "v_init"})
		writer.Write([]byte("initial"))
		writer.Close()
	}

	t.Run("group", func(t *testing.T) {
		t.Run("Set-Get", func(t *testing.T) {
			t.Parallel()
			writer, _ := store.BeginSet(ctx, "keyA", &daramjwee.Metadata{CacheTag: "v_setget"})
			writer.Write([]byte("from set-get"))
			writer.Close()
			r, m, err := store.GetStream(ctx, "keyA")
			assert.NoError(t, err)
			if err == nil {
				assert.Equal(t, "v_setget", m.CacheTag)
				r.Close()
			}
		})
		t.Run("Stat", func(t *testing.T) {
			t.Parallel()
			_, err := store.Stat(ctx, "keyB")
			assert.NoError(t, err)
		})
		t.Run("Delete", func(t *testing.T) {
			t.Parallel()
			err := store.Delete(ctx, "keyC")
			assert.NoError(t, err)
		})
		t.Run("Set-New", func(t *testing.T) {
			t.Parallel()
			writer, _ := store.BeginSet(ctx, "keyE", &daramjwee.Metadata{CacheTag: "v_new"})
			writer.Write([]byte("new key"))
			writer.Close()
		})
	})

	// Final state verification
	store.mu.RLock()
	defer store.mu.RUnlock()

	_, keyA_ok := store.data["keyA"]
	_, keyB_ok := store.data["keyB"]
	_, keyC_ok := store.data["keyC"]
	_, keyD_ok := store.data["keyD"]
	_, keyE_ok := store.data["keyE"]

	assert.True(t, keyA_ok)
	assert.True(t, keyB_ok)
	assert.False(t, keyC_ok, "keyC should have been deleted")
	assert.True(t, keyD_ok)
	assert.True(t, keyE_ok)
}

// TestMemStore_NegativeCache_NoBody tests that setting an item with IsNegative=true
// and writing no data results in a zero-byte entry.
func TestMemStore_NegativeCache_NoBody(t *testing.T) {
	ctx := context.Background()
	store := New(100, nil)
	key := "negative-cache-key"

	// Set an item with IsNegative=true and an empty body.
	meta := &daramjwee.Metadata{CacheTag: "v-neg", IsNegative: true}
	writer, err := store.BeginSet(ctx, key, meta)
	require.NoError(t, err)
	// Write *no* data to the writer.
	err = writer.Close()
	require.NoError(t, err)

	// Verify internal state.
	store.mu.RLock()
	entry, ok := store.data[key]
	require.True(t, ok, "Entry should exist in the map")
	assert.Len(t, entry.value, 0, "Internal value should be a zero-length byte slice")
	store.mu.RUnlock()

	// Verify via GetStream.
	reader, retrievedMeta, err := store.GetStream(ctx, key)
	require.NoError(t, err)
	defer reader.Close()

	// Check metadata
	assert.True(t, retrievedMeta.IsNegative)
	assert.Equal(t, "v-neg", retrievedMeta.CacheTag)

	// Check body
	readBytes, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Len(t, readBytes, 0, "Retrieved body should be empty for a negative cache entry")
}

// TestMemStore_SetEmptyValue tests setting an empty value.
func TestMemStore_SetEmptyValue(t *testing.T) {
	ctx := context.Background()
	store := New(100, nil)
	key := "empty-value-key"
	etag := "v_empty"

	// Set empty data
	writer, err := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: etag})
	require.NoError(t, err)
	// Write nothing
	err = writer.Close()
	require.NoError(t, err)

	// Verify size and existence
	assert.Equal(t, int64(0), store.currentSize)
	reader, meta, err := store.GetStream(ctx, key)
	require.NoError(t, err)
	defer reader.Close()

	readBytes, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Equal(t, "", string(readBytes))
	assert.Equal(t, etag, meta.CacheTag)
}

// TestMemStore_MetadataFields ensures all metadata fields are stored and retrieved correctly.
func TestMemStore_MetadataFields(t *testing.T) {
	ctx := context.Background()
	store := New(0, nil)
	key := "metadata-test-key"
	now := time.Now().Truncate(time.Millisecond) // Truncate for reliable comparison

	// 1. Set data with complex metadata
	originalMeta := &daramjwee.Metadata{
		CacheTag:   "v-complex",
		CachedAt:   now,
		IsNegative: true,
	}
	writer, err := store.BeginSet(ctx, key, originalMeta)
	require.NoError(t, err)
	err = writer.Close()
	require.NoError(t, err)

	// 2. Get data and verify metadata
	_, retrievedMeta, err := store.GetStream(ctx, key)
	require.NoError(t, err)
	require.NotNil(t, retrievedMeta)

	assert.Equal(t, originalMeta.CacheTag, retrievedMeta.CacheTag)
	assert.True(t, originalMeta.CachedAt.Equal(retrievedMeta.CachedAt), "GraceUntil should be equal")
	assert.Equal(t, originalMeta.IsNegative, retrievedMeta.IsNegative)

	// 3. Stat data and verify metadata
	retrievedMetaFromStat, err := store.Stat(ctx, key)
	require.NoError(t, err)
	require.NotNil(t, retrievedMetaFromStat)

	assert.Equal(t, originalMeta.CacheTag, retrievedMetaFromStat.CacheTag)
	assert.True(t, originalMeta.CachedAt.Equal(retrievedMetaFromStat.CachedAt), "GraceUntil from Stat should be equal")
	assert.Equal(t, originalMeta.IsNegative, retrievedMetaFromStat.IsNegative)
}

func TestMemStore_NormalizesNilMetadataToEmptyMetadata(t *testing.T) {
	ctx := context.Background()
	store := New(0, nil)
	key := "nil-metadata-key"

	writer, err := store.BeginSet(ctx, key, nil)
	require.NoError(t, err)
	_, err = writer.Write([]byte("value"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	reader, meta, err := store.GetStream(ctx, key)
	require.NoError(t, err)
	defer reader.Close()
	require.NotNil(t, meta)
	assert.Empty(t, meta.CacheTag)
	assert.False(t, meta.IsNegative)
	assert.True(t, meta.CachedAt.IsZero())

	statMeta, err := store.Stat(ctx, key)
	require.NoError(t, err)
	require.NotNil(t, statMeta)
	assert.Empty(t, statMeta.CacheTag)
	assert.False(t, statMeta.IsNegative)
	assert.True(t, statMeta.CachedAt.IsZero())
}

func TestMemStore_OldSinkTerminalCallsDoNotAffectNewWrite(t *testing.T) {
	ctx := context.Background()
	store := New(0, nil)

	first, err := store.BeginSet(ctx, "first", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = first.Write([]byte("first-value"))
	require.NoError(t, err)
	require.NoError(t, first.Close())

	second, err := store.BeginSet(ctx, "second", &daramjwee.Metadata{CacheTag: "v2"})
	require.NoError(t, err)
	_, err = second.Write([]byte("second-value"))
	require.NoError(t, err)

	require.NoError(t, first.Abort())
	require.NoError(t, second.Close())

	reader, meta, err := store.GetStream(ctx, "second")
	require.NoError(t, err)
	defer reader.Close()

	body, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, "second-value", string(body))
	require.NotNil(t, meta)
	require.Equal(t, "v2", meta.CacheTag)
}

func TestMemStore_ReturnsMetadataCopies(t *testing.T) {
	ctx := context.Background()
	store := New(0, nil)
	key := "copy-meta-key"

	writer, err := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	_, metaFromGet, err := store.GetStream(ctx, key)
	require.NoError(t, err)
	metaFromGet.CacheTag = "mutated-get"

	metaFromStat, err := store.Stat(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "v1", metaFromStat.CacheTag)
}

func TestMemStore_EvictionNotifiesPolicyRemove(t *testing.T) {
	ctx := context.Background()
	policy := newMockPolicy()
	store := New(5, policy)

	policy.setKeysToEvict("key1")

	writer1, err := store.BeginSet(ctx, "key1", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = writer1.Write([]byte("12345"))
	require.NoError(t, err)
	require.NoError(t, writer1.Close())

	writer2, err := store.BeginSet(ctx, "key2", &daramjwee.Metadata{CacheTag: "v2"})
	require.NoError(t, err)
	_, err = writer2.Write([]byte("67890"))
	require.NoError(t, err)
	require.NoError(t, writer2.Close())

	assert.Contains(t, policy.removed, "key1")
}

// badPolicy is a mock EvictionPolicy that can be configured to return non-existent keys.
type badPolicy struct {
	EvictFunc func() []string
}

// Touch does nothing.
func (p *badPolicy) Touch(key string) {}

// Add does nothing.
func (p *badPolicy) Add(key string, size int64) {}

// Remove does nothing.
func (p *badPolicy) Remove(key string) {}

// Evict returns a predefined list of keys, or non-existent keys by default.
func (p *badPolicy) Evict() []string {
	if p.EvictFunc != nil {
		return p.EvictFunc()
	}
	return []string{"non-existent-key-1", "non-existent-key-2"}
}

// TestMemStore_EvictionLoop_WithBadPolicy verifies that MemStore does not enter an infinite loop
// or deadlock when the EvictionPolicy continuously returns invalid (non-existent) keys.
func TestMemStore_EvictionLoop_WithBadPolicy(t *testing.T) {
	ctx := context.Background()
	policy := &badPolicy{}
	store := New(100, policy)

	// Add a first item that fits within capacity.
	writer1, err := store.BeginSet(ctx, "key1", &daramjwee.Metadata{})
	require.NoError(t, err)
	_, err = writer1.Write(make([]byte, 80)) // 80 bytes
	require.NoError(t, err)
	err = writer1.Close()
	require.NoError(t, err)

	// Add a second item that exceeds capacity, triggering the eviction loop.
	writer2, err := store.BeginSet(ctx, "key2", &daramjwee.Metadata{})
	require.NoError(t, err)
	_, err = writer2.Write(make([]byte, 80)) // 80 bytes. Total=160, Capacity=100
	require.NoError(t, err)

	// Verify that Close() completes within a reasonable time, without looping indefinitely.
	closeDone := make(chan struct{})
	go func() {
		err = writer2.Close()
		require.NoError(t, err) // Should complete without error
		close(closeDone)
	}()

	select {
	case <-closeDone:
		// Test passed: Close() returned successfully.
	case <-time.After(500 * time.Millisecond):
		t.Fatal("writer.Close() did not complete in time, potential infinite loop detected.")
	}

	// Final state verification
	store.mu.RLock()
	defer store.mu.RUnlock()
	assert.Equal(t, int64(160), store.currentSize, "Eviction should have failed, so size should be the sum of both items.")
	_, key1Exists := store.data["key1"]
	_, key2Exists := store.data["key2"]
	assert.True(t, key1Exists, "key1 should still exist")
	assert.True(t, key2Exists, "key2 should still exist")
}

// BenchmarkMemStore_ConcurrentReadWrite measures the read/write performance of MemStore
// under high concurrency. This benchmark helps identify lock contention issues.
func BenchmarkMemStore_ConcurrentReadWrite(b *testing.B) {
	store := New(0, nil) // No capacity limit
	ctx := context.Background()
	key := "benchmark-key"
	data := []byte("benchmark-data")

	// Pre-populate with one item before starting the benchmark.
	writer, _ := store.BeginSet(ctx, key, &daramjwee.Metadata{})
	writer.Write(data)
	writer.Close()

	// Run the benchmark in parallel.
	b.RunParallel(func(pb *testing.PB) {
		r := rand.New(rand.NewSource(time.Now().UnixNano()))

		for pb.Next() {
			if r.Intn(2) == 0 {
				// Read operation
				reader, _, err := store.GetStream(ctx, key)
				if err == nil {
					// 실제 읽는 동작을 시뮬레이션
					io.Copy(io.Discard, reader)
					reader.Close()
				}
			} else {
				// Write operation
				writer, err := store.BeginSet(ctx, key, &daramjwee.Metadata{})
				if err == nil {
					writer.Write(data)
					writer.Close()
				}
			}
		}
	})
}

func TestMemStore_DoubleCloseDoesNotCorruptConcurrentReader(t *testing.T) {
	ctx := context.Background()
	store := New(0, nil)
	payload := "abcdefghijklmnopqrstuvwxyz0123456789"

	w, err := store.BeginSet(ctx, "k", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = w.Write([]byte(payload))
	require.NoError(t, err)
	require.NoError(t, w.Close())

	// Single-goroutine deterministic reproduction:
	// r1 closes -> returns to pool; r2 gets same object from pool; r1 closes again -> must not wipe r2!
	r1, _, err := store.GetStream(ctx, "k")
	require.NoError(t, err)
	require.NoError(t, r1.Close())

	r2, _, err := store.GetStream(ctx, "k")
	require.NoError(t, err)
	require.NoError(t, r1.Close()) // double close on r1

	got, err := io.ReadAll(r2)
	require.NoError(t, err)
	require.NoError(t, r2.Close())
	assert.Equal(t, payload, string(got), "double close on previous reader must not corrupt new reader")
}

func TestMemStore_OversizedItemDoesNotWipeCache(t *testing.T) {
	ctx := context.Background()
	p := newMockPolicy()
	p.setKeysToEvict("existing")
	store := New(10, p)

	w1, err := store.BeginSet(ctx, "existing", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = w1.Write([]byte("12345"))
	require.NoError(t, err)
	require.NoError(t, w1.Close())

	w2, err := store.BeginSet(ctx, "huge", &daramjwee.Metadata{CacheTag: "v2"})
	require.NoError(t, err)
	_, err = w2.Write([]byte("0123456789ABCDEF")) // 16 bytes > capacity 10
	require.NoError(t, err)
	require.NoError(t, w2.Close())

	// Existing entry must survive; oversized entry must not be stored.
	r, _, err := store.GetStream(ctx, "existing")
	require.NoError(t, err, "oversized write must not wipe existing entries")
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	assert.Equal(t, "12345", string(got))

	_, _, err = store.GetStream(ctx, "huge")
	assert.ErrorIs(t, err, daramjwee.ErrNotFound)
}

func TestMemStore_DoesNotSelfEvictWrittenItem(t *testing.T) {
	ctx := context.Background()
	p := newMockPolicy()
	// Policy tries to evict the just-written key first, then the old key.
	p.setKeysToEvict("new-key", "old-key")
	store := New(20, p)

	w1, err := store.BeginSet(ctx, "old-key", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = w1.Write([]byte("0123456789")) // 10 bytes
	require.NoError(t, err)
	require.NoError(t, w1.Close())

	w2, err := store.BeginSet(ctx, "new-key", &daramjwee.Metadata{CacheTag: "v2"})
	require.NoError(t, err)
	_, err = w2.Write([]byte("0123456789ABCDE")) // 15 bytes (<= 20 capacity)
	require.NoError(t, err)
	require.NoError(t, w2.Close())

	r, _, err := store.GetStream(ctx, "new-key")
	require.NoError(t, err, "newly written item within capacity must not be self-evicted")
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	assert.Equal(t, "0123456789ABCDE", string(got))
	assert.Equal(t, int64(15), store.currentSize)
}

func TestMemStore_EvictionTerminatesWhenPolicyReturnsSelfThenNonExistentKey(t *testing.T) {
	ctx := context.Background()
	p := newMockPolicy()
	p.setKeysToEvict("b", "ghost", "ghost")
	store := New(10, p)

	w1, err := store.BeginSet(ctx, "a", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = w1.Write([]byte("123456"))
	require.NoError(t, err)
	require.NoError(t, w1.Close())

	w2, err := store.BeginSet(ctx, "b", &daramjwee.Metadata{CacheTag: "v2"})
	require.NoError(t, err)
	_, err = w2.Write([]byte("abcdef"))
	require.NoError(t, err)
	require.NoError(t, w2.Close())
}
