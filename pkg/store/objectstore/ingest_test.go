package objectstore

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"log/slog"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/mrchypark/daramjwee"
	internalcatalog "github.com/mrchypark/daramjwee/pkg/store/objectstore/internal/catalog"
)

func TestStore_BeginSetIsNotVisibleBeforeClose(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "local-key", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "hello, local ingest")
	require.NoError(t, err)

	_, err = store.Stat(ctx, "local-key")
	require.ErrorIs(t, err, daramjwee.ErrNotFound)

	require.NoError(t, writer.Close())

	stream, meta, err := store.GetStream(ctx, "local-key")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "hello, local ingest", string(body))
	assert.Equal(t, "v1", meta.CacheTag)
}

func TestStore_StagedWriteCommitsOnlyOnCommit(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginStagedSet(ctx, "staged-local-key", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "hello staged local")
	require.NoError(t, err)

	_, err = store.Stat(ctx, "staged-local-key")
	require.ErrorIs(t, err, daramjwee.ErrNotFound)

	require.NoError(t, writer.Commit(ctx))

	stream, meta, err := store.GetStream(ctx, "staged-local-key")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "hello staged local", string(body))
	assert.Equal(t, "v1", meta.CacheTag)
}

func TestStore_BeginStagedSetAcceptsNilContext(t *testing.T) {
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginStagedSet(context.Background(), "staged-nil-context", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "nil context staged")
	require.NoError(t, err)
	require.NoError(t, writer.Commit(context.Background()))

	stream, meta, err := store.GetStream(context.Background(), "staged-nil-context")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "nil context staged", string(body))
	assert.Equal(t, "v1", meta.CacheTag)
	stat, err := store.Stat(context.Background(), "staged-nil-context")
	require.NoError(t, err)
	assert.Equal(t, "v1", stat.CacheTag)
	require.NoError(t, store.Delete(context.Background(), "staged-nil-context"))
}

func TestStore_BeginStagedSetRejectsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)

	writer, err := store.BeginStagedSet(ctx, "staged-canceled-begin", &daramjwee.Metadata{CacheTag: "v1"})
	require.Nil(t, writer)
	require.ErrorIs(t, err, context.Canceled)
	require.Contains(t, err.Error(), "objectstore: begin staged set")
}

func TestStore_StagedAbortLeavesNoVisibleLocalEntry(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginStagedSet(ctx, "staged-abort-local", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "partial")
	require.NoError(t, err)
	require.NoError(t, writer.Abort())

	_, err = store.Stat(ctx, "staged-abort-local")
	require.ErrorIs(t, err, daramjwee.ErrNotFound)
}

func TestStore_CanceledStagedCommitLeavesNoVisibleLocalEntry(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginStagedSet(ctx, "staged-cancel-local", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "partial")
	require.NoError(t, err)

	commitCtx, cancel := context.WithCancel(ctx)
	cancel()
	err = writer.Commit(commitCtx)
	require.ErrorIs(t, err, context.Canceled)
	require.Contains(t, err.Error(), "objectstore: commit")

	_, err = store.Stat(ctx, "staged-cancel-local")
	require.ErrorIs(t, err, daramjwee.ErrNotFound)
}

func TestStore_CommitAfterAbortDoesNotReportSuccess(t *testing.T) {
	ctx := context.Background()
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler), WithDir(t.TempDir()))
	store.autoFlush = false

	writer, err := store.BeginStagedSet(ctx, "aborted-writer", nil)
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)
	require.NoError(t, writer.Abort())
	require.ErrorIs(t, writer.Commit(ctx), io.ErrClosedPipe)

	_, err = store.Stat(ctx, "aborted-writer")
	require.ErrorIs(t, err, daramjwee.ErrNotFound)
}

func TestStore_BeginSetDoesNotHoldKeyLockForWriterLifetime(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	first, err := store.BeginSet(ctx, "same-key-overlap", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(first, "first")
	require.NoError(t, err)

	type beginResult struct {
		sink daramjwee.WriteSink
		err  error
	}
	secondReady := make(chan beginResult, 1)
	go func() {
		sink, err := store.BeginSet(ctx, "same-key-overlap", &daramjwee.Metadata{CacheTag: "v2"})
		secondReady <- beginResult{sink: sink, err: err}
	}()

	var second daramjwee.WriteSink
	select {
	case result := <-secondReady:
		require.NoError(t, result.err)
		second = result.sink
	case <-time.After(5 * time.Second):
		require.NoError(t, first.Abort())
		result := <-secondReady
		if result.sink != nil {
			_ = result.sink.Abort()
		}
		t.Fatal("second BeginSet blocked on first writer lifetime")
	}

	require.NoError(t, second.Abort())
	require.NoError(t, first.Abort())
}

func TestStore_LateCloseDoesNotOverwriteNewerVisibleValue(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	first, err := store.BeginSet(ctx, "late-close", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(first, "first")
	require.NoError(t, err)

	type beginResult struct {
		sink daramjwee.WriteSink
		err  error
	}
	secondReady := make(chan beginResult, 1)
	go func() {
		sink, err := store.BeginSet(ctx, "late-close", &daramjwee.Metadata{CacheTag: "v2"})
		secondReady <- beginResult{sink: sink, err: err}
	}()

	var second daramjwee.WriteSink
	select {
	case result := <-secondReady:
		require.NoError(t, result.err)
		second = result.sink
	case <-time.After(100 * time.Millisecond):
		require.NoError(t, first.Abort())
		result := <-secondReady
		if result.sink != nil {
			_ = result.sink.Abort()
		}
		t.Fatal("second BeginSet blocked on first writer lifetime")
	}

	_, err = io.WriteString(second, "second")
	require.NoError(t, err)
	require.NoError(t, second.Close())
	require.NoError(t, first.Close())

	stream, meta, err := store.GetStream(ctx, "late-close")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "v2", meta.CacheTag)
	assert.Equal(t, "second", string(body))
}

func TestStore_LateCloseDoesNotResurrectDeletedKey(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "delete-race", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)

	require.NoError(t, store.Delete(ctx, "delete-race"))
	require.NoError(t, writer.Close())

	_, err = store.Stat(ctx, "delete-race")
	require.ErrorIs(t, err, daramjwee.ErrNotFound)
}

func TestStore_BeginSetGenerationPrecedesDelayedSegmentOpen(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	realOpenSegmentWriter := store.openSegmentWriter
	blockOpen := make(chan struct{})
	openEntered := make(chan struct{}, 1)
	store.openSegmentWriter = func(root, shard, segmentID string) (segmentWriter, error) {
		openEntered <- struct{}{}
		<-blockOpen
		return realOpenSegmentWriter(root, shard, segmentID)
	}
	defer func() {
		store.openSegmentWriter = realOpenSegmentWriter
	}()

	type beginResult struct {
		sink daramjwee.WriteSink
		err  error
	}
	beginDone := make(chan beginResult, 1)
	go func() {
		sink, err := store.BeginSet(ctx, "delayed-open-delete-race", &daramjwee.Metadata{CacheTag: "v1"})
		beginDone <- beginResult{sink: sink, err: err}
	}()

	select {
	case <-openEntered:
	case <-time.After(time.Second):
		t.Fatal("segment open hook was not reached")
	}

	require.NoError(t, store.Delete(ctx, "delayed-open-delete-race"))
	close(blockOpen)

	result := <-beginDone
	require.NoError(t, result.err)
	writer := result.sink
	require.NotNil(t, writer)

	_, err := io.WriteString(writer, "payload")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	_, err = store.Stat(ctx, "delayed-open-delete-race")
	require.ErrorIs(t, err, daramjwee.ErrNotFound)
}

func TestStore_AbortLeavesNoVisibleLocalEntry(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "abort-local", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "partial")
	require.NoError(t, err)
	require.NoError(t, writer.Abort())

	_, err = store.Stat(ctx, "abort-local")
	require.ErrorIs(t, err, daramjwee.ErrNotFound)
}

func TestStore_ReopenRecoversPublishedLocalEntries(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	bucket := objstore.NewInMemBucket()

	store := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "recover-key", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "recoverable payload")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	reopened := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	disableAutoFlush(reopened)

	stream, meta, err := reopened.GetStream(ctx, "recover-key")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "recoverable payload", string(body))
	assert.Equal(t, "v1", meta.CacheTag)
}

func TestStore_MissingLocalSegmentDoesNotRemainVisible(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "missing-segment", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	segments, err := filepath.Glob(filepath.Join(dataDir, "ingest", "sealed", "*", "*.seg"))
	require.NoError(t, err)
	require.Len(t, segments, 1)
	require.NoError(t, os.Remove(segments[0]))

	_, err = store.Stat(ctx, "missing-segment")
	require.ErrorIs(t, err, daramjwee.ErrReadStateUncertain)

	_, _, err = store.GetStream(ctx, "missing-segment")
	require.ErrorIs(t, err, daramjwee.ErrReadStateUncertain)
}

func TestStore_MissingLocalSegmentDoesNotFallBackToOlderRemoteGeneration(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	bucket := objstore.NewInMemBucket()
	store := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	oldBlobPath := store.blobPath("missing-segment-remote-fallback", "remote-v1")
	require.NoError(t, bucket.Upload(ctx, oldBlobPath, strings.NewReader("remote-old")))
	require.NoError(t, store.publishManifest(ctx, "missing-segment-remote-fallback", oldBlobPath, int64(len("remote-old")), &daramjwee.Metadata{CacheTag: "remote-v1"}))

	writer, err := store.BeginSet(ctx, "missing-segment-remote-fallback", &daramjwee.Metadata{CacheTag: "local-v2"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "local-new")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	segments, err := filepath.Glob(filepath.Join(dataDir, "ingest", "sealed", "*", "*.seg"))
	require.NoError(t, err)
	require.Len(t, segments, 1)
	require.NoError(t, os.Remove(segments[0]))

	_, statErr := store.Stat(ctx, "missing-segment-remote-fallback")
	require.ErrorIs(t, statErr, daramjwee.ErrReadStateUncertain)

	_, _, getErr := store.GetStream(ctx, "missing-segment-remote-fallback")
	require.ErrorIs(t, getErr, daramjwee.ErrReadStateUncertain)

	reopened := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	disableAutoFlush(reopened)
	_, reopenErr := reopened.Stat(ctx, "missing-segment-remote-fallback")
	require.ErrorIs(t, reopenErr, daramjwee.ErrReadStateUncertain)
}

func TestStore_MissingLocalSegmentFallsBackToCurrentRemoteGeneration(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	bucket := objstore.NewInMemBucket()
	store := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "missing-segment-remote-live", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "remote-current")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	entry, ok := store.catalog.Get("missing-segment-remote-live")
	require.True(t, ok)

	remotePath := store.blobPath("missing-segment-remote-live", "remote-v1")
	require.NoError(t, bucket.Upload(ctx, remotePath, strings.NewReader("remote-current")))
	remoteEntry := checkpointEntry{SegmentPath: remotePath, Length: int64(len("remote-current")), Metadata: entry.Metadata}
	require.NoError(t, store.publishCheckpoint(ctx, shardForKey("missing-segment-remote-live"), map[string]checkpointEntry{"missing-segment-remote-live": remoteEntry}))
	uploadRemoteEntryForTest(t, ctx, store, "missing-segment-remote-live", remoteEntry)
	_, updateErr := store.updateLocalEntry("missing-segment-remote-live", func(current localCatalogEntry, exists bool) (localCatalogEntry, bool) {
		require.True(t, exists)
		current.RemotePath = remotePath
		current.RemoteOffset = 0
		return current, true
	})
	require.NoError(t, updateErr)

	segments, err := filepath.Glob(filepath.Join(dataDir, "ingest", "sealed", "*", "*.seg"))
	require.NoError(t, err)
	require.Len(t, segments, 1)
	require.NoError(t, os.Remove(segments[0]))

	stream, meta, err := store.GetStream(ctx, "missing-segment-remote-live")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "remote-current", string(body))
	assert.Equal(t, "v1", meta.CacheTag)

	reopened := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	disableAutoFlush(reopened)

	reopenedStream, reopenedMeta, err := reopened.GetStream(ctx, "missing-segment-remote-live")
	require.NoError(t, err)
	defer reopenedStream.Close()

	reopenedBody, err := io.ReadAll(reopenedStream)
	require.NoError(t, err)
	assert.Equal(t, "remote-current", string(reopenedBody))
	assert.Equal(t, "v1", reopenedMeta.CacheTag)
}

func TestStore_OverwriteRemovesPreviousPublishedLocalSegment(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	write := func(key, etag, body string) {
		t.Helper()
		writer, err := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: etag})
		require.NoError(t, err)
		_, err = io.WriteString(writer, body)
		require.NoError(t, err)
		require.NoError(t, writer.Close())
	}

	write("overwrite-local", "v1", "old")
	write("overwrite-local", "v2", "new")

	segments, err := filepath.Glob(filepath.Join(dataDir, "ingest", "sealed", "*", "*.seg"))
	require.NoError(t, err)
	require.Len(t, segments, 1)
}

func TestStore_FlushUpdateSkipsKeyWhenNewerLocalEntryWasPublished(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	write := func(key, etag, body string) {
		t.Helper()
		writer, err := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: etag})
		require.NoError(t, err)
		_, err = io.WriteString(writer, body)
		require.NoError(t, err)
		require.NoError(t, writer.Close())
	}

	write("flush-stale-key", "v1", "old")
	expectedEntries := store.catalog.Entries()
	expected := expectedEntries["flush-stale-key"]

	write("flush-stale-key", "v2", "new")

	staleUpdate := expected
	staleUpdate.RemotePath = "remote/old.seg"
	staleUpdate.RemoteOffset = 0

	require.NoError(t, store.commitFlushUpdates(expectedEntries, map[string]localCatalogEntry{
		"flush-stale-key": staleUpdate,
	}))

	current, ok := store.catalog.Get("flush-stale-key")
	require.True(t, ok)
	assert.Equal(t, "v2", current.Metadata.CacheTag)
	assert.Empty(t, current.RemotePath)

	stream, meta, err := store.GetStream(ctx, "flush-stale-key")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "new", string(body))
	assert.Equal(t, "v2", meta.CacheTag)
}

func TestStore_DeleteRemovesPublishedLocalSegment(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "delete-local-segment", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	require.NoError(t, store.Delete(ctx, "delete-local-segment"))

	segments, err := filepath.Glob(filepath.Join(dataDir, "ingest", "sealed", "*", "*.seg"))
	require.NoError(t, err)
	require.Empty(t, segments)
}

func TestStore_OverwriteDefersPreviousSegmentRemovalUntilReaderCloses(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	write := func(key, etag, body string) {
		t.Helper()
		writer, err := store.BeginSet(ctx, key, &daramjwee.Metadata{CacheTag: etag})
		require.NoError(t, err)
		_, err = io.WriteString(writer, body)
		require.NoError(t, err)
		require.NoError(t, writer.Close())
	}

	write("overwrite-reader", "v1", "old")

	oldStream, oldMeta, err := store.GetStream(ctx, "overwrite-reader")
	require.NoError(t, err)
	require.Equal(t, "v1", oldMeta.CacheTag)

	segmentsBefore, err := filepath.Glob(filepath.Join(dataDir, "ingest", "sealed", "*", "*.seg"))
	require.NoError(t, err)
	require.Len(t, segmentsBefore, 1)
	oldSegment := segmentsBefore[0]

	write("overwrite-reader", "v2", "new")

	_, err = os.Stat(oldSegment)
	require.NoError(t, err)

	newStream, newMeta, err := store.GetStream(ctx, "overwrite-reader")
	require.NoError(t, err)
	defer newStream.Close()
	require.Equal(t, "v2", newMeta.CacheTag)

	newBody, err := io.ReadAll(newStream)
	require.NoError(t, err)
	assert.Equal(t, "new", string(newBody))

	oldBody, err := io.ReadAll(oldStream)
	require.NoError(t, err)
	assert.Equal(t, "old", string(oldBody))
	require.NoError(t, oldStream.Close())

	_, err = os.Stat(oldSegment)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestStore_DeleteDefersSegmentRemovalUntilReaderCloses(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "delete-reader", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	stream, meta, err := store.GetStream(ctx, "delete-reader")
	require.NoError(t, err)
	require.Equal(t, "v1", meta.CacheTag)

	segments, err := filepath.Glob(filepath.Join(dataDir, "ingest", "sealed", "*", "*.seg"))
	require.NoError(t, err)
	require.Len(t, segments, 1)
	segmentPath := segments[0]

	require.NoError(t, store.Delete(ctx, "delete-reader"))

	_, err = os.Stat(segmentPath)
	require.NoError(t, err)

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "payload", string(body))
	require.NoError(t, stream.Close())

	_, err = os.Stat(segmentPath)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestStore_ReopenSweepsOrphanedLocalSegments(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	bucket := objstore.NewInMemBucket()
	store := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "live-key", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "live payload")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	orphanPath := filepath.Join(dataDir, "ingest", "sealed", shardForKey("orphan-key"), "orphan.seg")
	require.NoError(t, os.MkdirAll(filepath.Dir(orphanPath), 0o755))
	require.NoError(t, os.WriteFile(orphanPath, []byte("orphan"), 0o644))

	reopened := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	disableAutoFlush(reopened)
	require.NoError(t, reopened.ensureReady())

	_, err = os.Stat(orphanPath)
	require.ErrorIs(t, err, os.ErrNotExist)

	stream, meta, err := reopened.GetStream(ctx, "live-key")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "live payload", string(body))
	assert.Equal(t, "v1", meta.CacheTag)
}

func TestStore_ReopenCatalogSyncFailureDoesNotSweepSegments(t *testing.T) {
	dataDir := t.TempDir()
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler), WithDir(dataDir))
	store.autoFlush = false

	writer, err := store.BeginSet(context.Background(), "preserved-key", nil)
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	entry, ok := store.catalog.Get("preserved-key")
	require.True(t, ok)

	open := openCatalog
	openCatalog = func(string) (*internalcatalog.Catalog, error) {
		return nil, errors.New("sync dir failed")
	}
	t.Cleanup(func() { openCatalog = open })

	reopened := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler), WithDir(dataDir))
	require.ErrorContains(t, reopened.ensureReady(), "sync dir failed")
	require.FileExists(t, entry.SegmentPath)
}

func TestStore_ReopenSweepsAbandonedActiveSegments(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	bucket := objstore.NewInMemBucket()
	store := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "live-key", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "live payload")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	activeDir := filepath.Join(dataDir, "ingest", "active", shardForKey("abandoned-key"))
	require.NoError(t, os.MkdirAll(activeDir, 0o755))
	abandonedPath := filepath.Join(activeDir, "abandoned.seg")
	require.NoError(t, os.WriteFile(abandonedPath, []byte("partial"), 0o644))
	unknownPath := filepath.Join(activeDir, "keep.txt")
	require.NoError(t, os.WriteFile(unknownPath, []byte("unknown"), 0o644))

	reopened := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	disableAutoFlush(reopened)
	require.NoError(t, reopened.ensureReady())

	_, err = os.Stat(abandonedPath)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(unknownPath)
	require.NoError(t, err)

	stream, meta, err := reopened.GetStream(ctx, "live-key")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, "live payload", string(body))
	assert.Equal(t, "v1", meta.CacheTag)
}

func TestStore_ReopenFailsWhenRecoveryCannotPersistCatalogRepair(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	bucket := objstore.NewInMemBucket()
	store := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "recover-failure", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	segments, err := filepath.Glob(filepath.Join(dataDir, "ingest", "sealed", "*", "*.seg"))
	require.NoError(t, err)
	require.Len(t, segments, 1)
	require.NoError(t, os.Remove(segments[0]))

	catalogDir := filepath.Join(dataDir, "catalog")
	require.NoError(t, os.Chmod(catalogDir, 0o555))
	t.Cleanup(func() {
		_ = os.Chmod(catalogDir, 0o755)
	})

	reopened := New(
		bucket,
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)

	_, err = reopened.Stat(ctx, "recover-failure")
	require.Error(t, err)
	require.Contains(t, err.Error(), "failed to recover local objectstore state")
}

func TestStore_CloseFailureDoesNotLeaveSealedSegmentVisible(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "close-failure", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)

	catalogDir := filepath.Join(dataDir, "catalog")
	require.NoError(t, os.Chmod(catalogDir, 0o555))
	t.Cleanup(func() {
		_ = os.Chmod(catalogDir, 0o755)
	})

	err = writer.Close()
	require.Error(t, err)

	_, statErr := store.Stat(ctx, "close-failure")
	require.ErrorIs(t, statErr, daramjwee.ErrNotFound)

	segments, globErr := filepath.Glob(filepath.Join(dataDir, "ingest", "sealed", "*", "*.seg"))
	require.NoError(t, globErr)
	require.Empty(t, segments)
}

func TestStore_ClosePostRenameFailurePoisonsStoreAndPreservesBothSegments(t *testing.T) {
	ctx := context.Background()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(t.TempDir()),
	)
	store.autoFlush = false
	first, err := store.BeginSet(ctx, "postrename-failure", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(first, "first payload")
	require.NoError(t, err)
	require.NoError(t, first.Close())
	previous, ok := store.catalog.Get("postrename-failure")
	require.True(t, ok)

	store.flushMu.Lock()
	clear(store.pendingShards)
	store.flushMu.Unlock()

	failCatalogAfterCommit(store)

	writer, err := store.BeginSet(ctx, "postrename-failure", &daramjwee.Metadata{CacheTag: "v2"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "second payload")
	require.NoError(t, err)
	firstErr := writer.Close()
	require.ErrorContains(t, firstErr, "sync dir failed")
	require.ErrorIs(t, firstErr, ErrAmbiguousCommit)
	require.ErrorIs(t, writer.Close(), ErrAmbiguousCommit)

	entry, ok := store.catalog.Get("postrename-failure")
	require.True(t, ok)
	require.Equal(t, "v2", entry.Metadata.CacheTag)
	require.FileExists(t, previous.SegmentPath)
	require.FileExists(t, entry.SegmentPath)
	require.Len(t, localSegmentPaths(t, store.dataDir), 2)
	_, _, err = store.GetStream(ctx, "postrename-failure")
	require.ErrorIs(t, err, ErrAmbiguousCommit)

	store.flushMu.Lock()
	_, pending := store.pendingShards[shardForKey("postrename-failure")]
	store.flushMu.Unlock()
	require.True(t, pending)
}

func TestStore_DeletePostRenameFailurePreservesPreviousSegment(t *testing.T) {
	ctx := context.Background()
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler), WithDir(t.TempDir()))
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "postrename-delete", nil)
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	previous, ok := store.catalog.Get("postrename-delete")
	require.True(t, ok)

	store.flushMu.Lock()
	clear(store.pendingShards)
	store.flushMu.Unlock()
	failCatalogAfterCommit(store)

	err = store.Delete(ctx, "postrename-delete")
	require.ErrorContains(t, err, "sync dir failed")
	require.ErrorIs(t, err, ErrAmbiguousCommit)
	require.FileExists(t, previous.SegmentPath)
	entry, ok := store.catalog.Get("postrename-delete")
	require.True(t, ok)
	require.True(t, entry.Missing)
	_, _, err = store.GetStream(ctx, "postrename-delete")
	require.ErrorIs(t, err, ErrAmbiguousCommit)

	store.flushMu.Lock()
	_, pending := store.pendingShards[shardForKey("postrename-delete")]
	store.flushMu.Unlock()
	require.True(t, pending)
}

func TestStore_FlushUpdatePostRenameFailurePreservesPreviousSegment(t *testing.T) {
	ctx := context.Background()
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler), WithDir(t.TempDir()))
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "postrename-flush", nil)
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	expected := store.catalog.Entries()
	previous := expected["postrename-flush"]
	next := previous
	next.RemotePath = "remote/postrename-flush.seg"
	next.SegmentPath = ""
	failCatalogAfterCommit(store)

	err = store.commitFlushUpdates(expected, map[string]localCatalogEntry{"postrename-flush": next})
	require.ErrorContains(t, err, "sync dir failed")
	require.FileExists(t, previous.SegmentPath)
	entry, ok := store.catalog.Get("postrename-flush")
	require.True(t, ok)
	require.Equal(t, next, entry)
	require.ErrorIs(t, store.ensureReady(), ErrAmbiguousCommit)
}

func failCatalogAfterCommit(store *Store) {
	updateCatalog := store.updateCatalog
	if updateCatalog == nil {
		updateCatalog = store.catalog.Update
	}
	store.updateCatalog = func(key string, fn func(localCatalogEntry, bool) (localCatalogEntry, bool)) (bool, error) {
		committed, err := updateCatalog(key, fn)
		if err != nil || !committed {
			return committed, err
		}
		terminalErr := errors.Join(ErrAmbiguousCommit, errors.New("sync dir failed"))
		store.initErr = terminalErr
		return true, terminalErr
	}
}

func TestStore_FlushPendingChecksCatalogDurabilityWithoutPendingShards(t *testing.T) {
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler), WithDir(t.TempDir()))
	store.autoFlush = false
	failSync := true
	store.syncCatalog = func() error {
		if failSync {
			return errors.Join(ErrAmbiguousCommit, errors.New("sync dir failed"))
		}
		return nil
	}

	require.ErrorIs(t, store.flushPending(context.Background()), ErrAmbiguousCommit)
	failSync = false
	require.NoError(t, store.flushPending(context.Background()))
	require.NoError(t, store.Close())
}

func TestStore_ClosePreservesPendingCatalogAmbiguity(t *testing.T) {
	store := New(objstore.NewInMemBucket(), slog.New(slog.DiscardHandler), WithDir(t.TempDir()))
	store.syncCatalog = func() error {
		return errors.Join(ErrAmbiguousCommit, errors.New("sync dir failed"))
	}

	require.ErrorIs(t, store.Close(), ErrAmbiguousCommit)
	require.ErrorIs(t, store.Close(), ErrAmbiguousCommit)
}

func TestStore_CloseWaitsForActiveWriterAndFlushesIt(t *testing.T) {
	ctx := context.Background()
	bucket := objstore.NewInMemBucket()
	store := New(bucket, slog.New(slog.DiscardHandler), WithDir(t.TempDir()))
	store.autoFlush = false

	writer, err := store.BeginSet(ctx, "close-active-writer", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)

	closeDone := make(chan error, 1)
	go func() { closeDone <- store.Close() }()
	require.Eventually(t, store.isClosed.Load, time.Second, time.Millisecond)
	select {
	case err := <-closeDone:
		require.FailNow(t, "Close returned while a writer was active", "err: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	require.NoError(t, writer.Close())
	require.NoError(t, <-closeDone)

	reopened := New(bucket, slog.New(slog.DiscardHandler), WithDir(t.TempDir()))
	stream, _, err := reopened.GetStream(ctx, "close-active-writer")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stream.Close()) })
	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	require.Equal(t, "payload", string(body))
}

func TestStore_CommitSealFailureCleansStagingSegment(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	sealErr := errors.New("seal failed")
	store.openSegmentWriter = func(root, shard, segmentID string) (segmentWriter, error) {
		return newFailingSealSegmentWriter(root, shard, segmentID, sealErr, nil)
	}

	writer, err := store.BeginSet(ctx, "seal-failure", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)

	err = writer.Close()
	require.ErrorIs(t, err, sealErr)
	require.ErrorContains(t, err, "objectstore: commit: seal segment")

	activeSegments, err := filepath.Glob(filepath.Join(dataDir, "ingest", "active", "*", "*.seg"))
	require.NoError(t, err)
	require.Empty(t, activeSegments)
	sealedSegments, err := filepath.Glob(filepath.Join(dataDir, "ingest", "sealed", "*", "*.seg"))
	require.NoError(t, err)
	require.Empty(t, sealedSegments)
}

func TestStore_CommitSealFailureReturnsCleanupError(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithDir(dataDir),
	)
	store.autoFlush = false

	sealErr := errors.New("seal failed")
	cleanupErr := errors.New("cleanup failed")
	store.openSegmentWriter = func(root, shard, segmentID string) (segmentWriter, error) {
		return newFailingSealSegmentWriter(root, shard, segmentID, sealErr, cleanupErr)
	}

	writer, err := store.BeginSet(ctx, "seal-cleanup-failure", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = io.WriteString(writer, "payload")
	require.NoError(t, err)

	err = writer.Close()
	require.ErrorIs(t, err, sealErr)
	require.ErrorIs(t, err, cleanupErr)
	require.ErrorContains(t, err, "objectstore: commit: seal segment")
}

type failingSealSegmentWriter struct {
	activePath string
	sealedPath string
	sealErr    error
	cleanupErr error
}

func disableAutoFlush(store *Store) {
	store.flushMu.Lock()
	store.autoFlush = false
	store.flushMu.Unlock()
}

func newFailingSealSegmentWriter(root, shard, segmentID string, sealErr, cleanupErr error) (*failingSealSegmentWriter, error) {
	activeDir := filepath.Join(root, "ingest", "active", shard)
	sealedDir := filepath.Join(root, "ingest", "sealed", shard)
	if err := os.MkdirAll(activeDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(sealedDir, 0o755); err != nil {
		return nil, err
	}
	activePath := filepath.Join(activeDir, segmentID+".seg")
	if err := os.WriteFile(activePath, nil, 0o644); err != nil {
		return nil, err
	}
	return &failingSealSegmentWriter{
		activePath: activePath,
		sealedPath: filepath.Join(sealedDir, segmentID+".seg"),
		sealErr:    sealErr,
		cleanupErr: cleanupErr,
	}, nil
}

func (w *failingSealSegmentWriter) Write(p []byte) (int, error) {
	file, err := os.OpenFile(w.activePath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	return file.Write(p)
}

func (w *failingSealSegmentWriter) Seal() (string, int64, error) {
	if err := os.Rename(w.activePath, w.sealedPath); err != nil {
		return "", 0, err
	}
	return "", 0, w.sealErr
}

func (w *failingSealSegmentWriter) Abort() error {
	return errors.Join(removeLocalSegment(w.activePath), removeLocalSegment(w.sealedPath), w.cleanupErr)
}
