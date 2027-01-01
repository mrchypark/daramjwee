package objectstore

import (
	"context"
	"io"
	"os"
	"testing"
	"time"

	"log/slog"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/mrchypark/daramjwee"
)

func TestStore_UsableThroughStoreInterface(t *testing.T) {
	ctx := context.Background()
	var store daramjwee.Store = New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler))

	writer, err := store.BeginSet(ctx, "iface-key", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)

	_, err = io.WriteString(writer, "hello, objectstore")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	stream, meta, err := store.GetStream(ctx, "iface-key")
	require.NoError(t, err)
	require.NotNil(t, meta)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "hello, objectstore", string(body))
	assert.Equal(t, "v1", meta.CacheTag)
}

func TestStore_AbortLeavesNoVisibleEntry(t *testing.T) {
	ctx := context.Background()
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler))

	writer, err := store.BeginSet(ctx, "abort-key", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "partial")
	require.NoError(t, err)
	require.NoError(t, writer.Abort())

	_, err = store.Stat(ctx, "abort-key")
	assert.ErrorIs(t, err, daramjwee.ErrNotFound)
}

func TestStore_OverwriteReplacesVisibleValue(t *testing.T) {
	ctx := context.Background()
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler))

	writeObject := func(etag, body string) {
		t.Helper()
		writer, err := store.BeginSet(ctx, "overwrite-key", &daramjwee.Metadata{CacheTag: etag})
		require.NoError(t, err)
		_, err = io.WriteString(writer, body)
		require.NoError(t, err)
		require.NoError(t, writer.Close())
	}

	writeObject("v1", "old value")
	writeObject("v2", "new value")

	stream, meta, err := store.GetStream(ctx, "overwrite-key")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "new value", string(body))
	assert.Equal(t, "v2", meta.CacheTag)
}

func TestStore_DeleteRemovesVisibility(t *testing.T) {
	ctx := context.Background()
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler))

	writer, err := store.BeginSet(ctx, "delete-key", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "data")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	require.NoError(t, store.Delete(ctx, "delete-key"))
	_, err = store.Stat(ctx, "delete-key")
	assert.ErrorIs(t, err, daramjwee.ErrNotFound)
}

func TestStore_NegativeEntryWithNoBody(t *testing.T) {
	ctx := context.Background()
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler))

	writer, err := store.BeginSet(ctx, "negative-key", &daramjwee.Metadata{
		CacheTag:   "neg-v1",
		IsNegative: true,
		CachedAt:   time.Now().Truncate(time.Millisecond),
	})
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	stream, meta, err := store.GetStream(ctx, "negative-key")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Len(t, body, 0)
	assert.True(t, meta.IsNegative)
	assert.Equal(t, "neg-v1", meta.CacheTag)
}

func TestStore_MetadataRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler))
	now := time.Now().Truncate(time.Millisecond)

	writer, err := store.BeginSet(ctx, "meta-key", &daramjwee.Metadata{
		CacheTag:   "meta-v1",
		IsNegative: true,
		CachedAt:   now,
	})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "body")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	meta, err := store.Stat(ctx, "meta-key")
	require.NoError(t, err)
	assert.Equal(t, "meta-v1", meta.CacheTag)
	assert.True(t, meta.IsNegative)
	assert.True(t, meta.CachedAt.Equal(now))
}

func TestStore_InitErrorIsReturnedConsistentlyAcrossOperations(t *testing.T) {
	ctx := context.Background()
	file, err := os.CreateTemp(t.TempDir(), "objectstore-dir-file")
	require.NoError(t, err)
	require.NoError(t, file.Close())

	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(file.Name()),
	)
	require.Error(t, store.ensureReady())

	_, _, err = store.GetStream(ctx, "key")
	require.Error(t, err)
	assert.Equal(t, store.initErr, err)

	_, err = store.BeginSet(ctx, "key", &daramjwee.Metadata{CacheTag: "v1"})
	require.Error(t, err)
	assert.Equal(t, store.initErr, err)

	err = store.Delete(ctx, "key")
	require.Error(t, err)
	assert.Equal(t, store.initErr, err)

	_, err = store.Stat(ctx, "key")
	require.Error(t, err)
	assert.Equal(t, store.initErr, err)
}

func TestStore_InitErrorPreservesUnderlyingFilesystemFailure(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "objectstore-dir-file")
	require.NoError(t, err)
	require.NoError(t, file.Close())

	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(file.Name()),
	)

	require.Error(t, store.initErr)
	assert.Contains(t, store.initErr.Error(), file.Name())
}

func TestStore_OwnsObjectPathIncludesGCReceipts(t *testing.T) {
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler), WithDir(t.TempDir()), WithPrefix("prod/cache"))
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	assert.True(t, store.OwnsObjectPath("prod/cache/gc-receipts/00/receipt.json"))
	assert.False(t, store.OwnsObjectPath("other/gc-receipts/00/receipt.json"))
}

func TestStore_WriterConcurrentWriteAndAbortNoRace(t *testing.T) {
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler), WithDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	ctx := context.Background()
	for i := 0; i < 20; i++ {
		w, err := store.BeginSet(ctx, "race-key", &daramjwee.Metadata{CacheTag: "v1"})
		require.NoError(t, err)

		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = w.Write([]byte("payload-bytes"))
		}()
		_ = w.Abort()
		<-done
	}
}

func TestCheckpointCache_ConcurrentColdReadsBothPopulate(t *testing.T) {
	cc := newCheckpointCache(1<<20, time.Minute, time.Now)
	epochA := cc.entryReadEpoch("key-a")
	epochB := cc.entryReadEpoch("key-b")

	cc.setEntryIfEpoch("key-a", &checkpointEntry{SegmentPath: "seg-a"}, 32, epochA)
	cc.setEntryIfEpoch("key-b", &checkpointEntry{SegmentPath: "seg-b"}, 32, epochB)

	entryA, existsA, cachedA := cc.GetEntry("key-a")
	require.True(t, cachedA && existsA)
	assert.Equal(t, "seg-a", entryA.SegmentPath)

	entryB, existsB, cachedB := cc.GetEntry("key-b")
	require.True(t, cachedB && existsB)
	assert.Equal(t, "seg-b", entryB.SegmentPath)
}
