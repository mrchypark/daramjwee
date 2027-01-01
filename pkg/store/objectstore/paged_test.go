package objectstore

import (
	"bytes"
	"context"
	"io"
	"testing"

	"log/slog"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/mrchypark/daramjwee"
)

func TestStore_PagedReadRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithPagedThreshold(16),
		WithPageSize(8),
	)

	payload := bytes.Repeat([]byte("0123456789abcdef"), 32)
	writer, err := store.BeginSet(ctx, "paged-stream", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = writer.Write(payload)
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	stream, meta, err := store.GetStream(ctx, "paged-stream")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, payload, body)
	assert.Equal(t, "v1", meta.CacheTag)
}

func TestStore_NonPositivePageSizeFallsBackToDefaultForPagedReads(t *testing.T) {
	ctx := context.Background()
	store := New(
		objstore.NewInMemBucket(),
		slog.New(slog.DiscardHandler),
		WithPagedThreshold(4),
		WithPageSize(0),
	)

	payload := bytes.Repeat([]byte("abcd"), 128)
	writer, err := store.BeginSet(ctx, "fallback-page-size", &daramjwee.Metadata{CacheTag: "v1"})
	require.NoError(t, err)
	_, err = writer.Write(payload)
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	stream, meta, err := store.GetStream(ctx, "fallback-page-size")
	require.NoError(t, err)
	defer stream.Close()

	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, payload, body)
	assert.Equal(t, "v1", meta.CacheTag)
	assert.Positive(t, int(store.pageSize))
}
