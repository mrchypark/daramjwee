package daramjwee_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"

	"github.com/mrchypark/daramjwee"
	"github.com/mrchypark/daramjwee/pkg/store/filestore"
	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
	s3backend "github.com/mrchypark/daramjwee/pkg/store/objectstore/s3"
)

func TestFlociS3_BackendAndObjectStoreE2E(t *testing.T) {
	endpoint := os.Getenv("DJ_FLOCI_ENDPOINT")
	if endpoint == "" {
		t.Skip("set DJ_FLOCI_ENDPOINT (e.g. http://127.0.0.1:4566) to run Floci S3 integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	bucketName := fmt.Sprintf("daramjwee-floci-%d", time.Now().UnixNano())

	// Create bucket on Floci via AWS SDK v2.
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	require.NoError(t, err)
	rawClient := awss3.NewFromConfig(awsCfg, func(o *awss3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
	_, err = rawClient.CreateBucket(ctx, &awss3.CreateBucketInput{
		Bucket: aws.String(bucketName),
	})
	require.NoError(t, err)

	backend, err := s3backend.New(ctx, s3backend.Config{
		Bucket:              bucketName,
		Region:              "us-east-1",
		Endpoint:            endpoint,
		AccessKey:           "test",
		SecretKey:           "test",
		UsePathStyle:        true,
		SingleShotThreshold: 1 << 20, // 1 MiB to exercise both single-shot and multipart
		PartSize:            5 << 20, // 5 MiB S3 min
		UploadConcurrency:   4,
	})
	require.NoError(t, err)
	defer backend.Close()

	// 1. Direct Backend tests: NotFound, IfNotExists, IfMatch CAS, GetRange, Iter, DeleteBatch
	t.Run("BackendDirect", func(t *testing.T) {
		_, err := backend.Get(ctx, "missing-key")
		require.True(t, backend.IsNotFound(err), "expected NotFound, got %v", err)

		body1 := []byte("0123456789abcdef")
		require.NoError(t, backend.Upload(ctx, "direct/k1", bytes.NewReader(body1),
			objectstore.WithIfNotExists(),
			objectstore.WithContentSize(int64(len(body1))),
		))

		// Duplicate IfNotExists must fail with ConditionNotMet
		err = backend.Upload(ctx, "direct/k1", bytes.NewReader(body1),
			objectstore.WithIfNotExists(),
			objectstore.WithContentSize(int64(len(body1))),
		)
		require.True(t, backend.IsConditionNotMet(err), "expected ConditionNotMet on duplicate IfNotExists, got %v", err)

		attrs, err := backend.Attributes(ctx, "direct/k1")
		require.NoError(t, err)
		require.NotNil(t, attrs.Version)
		require.Equal(t, objectstore.VersionETag, attrs.Version.Type)
		require.Equal(t, int64(len(body1)), attrs.Size)

		// IfMatch succeeds with current ETag
		body2 := []byte("fedcba9876543210")
		require.NoError(t, backend.Upload(ctx, "direct/k1", bytes.NewReader(body2),
			objectstore.WithIfMatch(attrs.Version),
			objectstore.WithContentSize(int64(len(body2))),
		))

		// IfMatch with stale ETag fails
		err = backend.Upload(ctx, "direct/k1", bytes.NewReader(body2),
			objectstore.WithIfMatch(attrs.Version),
			objectstore.WithContentSize(int64(len(body2))),
		)
		require.True(t, backend.IsConditionNotMet(err), "expected ConditionNotMet on stale IfMatch, got %v", err)

		// GetRange
		rc, err := backend.GetRange(ctx, "direct/k1", 4, 6)
		require.NoError(t, err)
		gotRange, err := io.ReadAll(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		require.Equal(t, "ba9876", string(gotRange))

		// Multipart upload (> SingleShotThreshold of 1 MiB)
		large := bytes.Repeat([]byte("A"), 2<<20)
		require.NoError(t, backend.Upload(ctx, "direct/large", bytes.NewReader(large),
			objectstore.WithContentSize(int64(len(large))),
		))
		lrc, err := backend.Get(ctx, "direct/large")
		require.NoError(t, err)
		gotLarge, err := io.ReadAll(lrc)
		require.NoError(t, err)
		require.NoError(t, lrc.Close())
		require.Equal(t, len(large), len(gotLarge))

		// Iter + DeleteBatch
		var listed []string
		require.NoError(t, backend.Iter(ctx, "direct/", func(name string) error {
			listed = append(listed, name)
			return nil
		}))
		require.Len(t, listed, 2)

		failed, err := backend.DeleteBatch(ctx, listed)
		require.NoError(t, err)
		require.Empty(t, failed)

		_, err = backend.Get(ctx, "direct/k1")
		require.True(t, backend.IsNotFound(err))
	})

	// 2. Full objectstore.Store + daramjwee.Cache E2E (tiered write, flush, cold reopen, compact)
	t.Run("FullTieredObjectStore", func(t *testing.T) {
		logger := slog.New(slog.DiscardHandler)
		tier0, err := filestore.New(t.TempDir(), logger)
		require.NoError(t, err)

		tier1 := objectstore.New(backend, logger,
			objectstore.WithDir(t.TempDir()),
			objectstore.WithPrefix("e2e/floci"),
			objectstore.WithPackThreshold(64<<10),
			objectstore.WithPageSize(16<<10),
			objectstore.WithBlockCache(4<<20),
			objectstore.WithCheckpointCache(1<<20),
		)

		cache, err := daramjwee.New(logger,
			daramjwee.WithTiers(tier0, tier1),
			daramjwee.WithFreshness(time.Hour, time.Hour),
		)
		require.NoError(t, err)

		fetcher := &mockFetcher{
			content: "hello from floci s3 tiered cache",
			etag:    "v1",
		}
		resp, err := cache.Get(ctx, "floci-key-1", daramjwee.GetRequest{}, fetcher)
		require.NoError(t, err)
		got, err := io.ReadAll(resp)
		require.NoError(t, err)
		require.NoError(t, resp.Close())
		require.Equal(t, "hello from floci s3 tiered cache", string(got))

		// Wait for async persist to tier1 and flush cleanly via Close().
		cache.Close()
		require.NoError(t, tier1.Close())

		// Reopen fresh tier1 (empty local dir) and verify cold read from Floci S3!
		coldTier1 := objectstore.New(backend, logger,
			objectstore.WithDir(t.TempDir()),
			objectstore.WithPrefix("e2e/floci"),
			objectstore.WithPackThreshold(64<<10),
			objectstore.WithPageSize(16<<10),
			objectstore.WithBlockCache(4<<20),
			objectstore.WithCheckpointCache(1<<20),
		)
		defer coldTier1.Close()

		reader, meta, err := coldTier1.GetStream(ctx, "floci-key-1")
		require.NoError(t, err)
		coldBody, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.NoError(t, reader.Close())
		require.Equal(t, "hello from floci s3 tiered cache", string(coldBody))
		require.Equal(t, "v1", meta.CacheTag)

		// Delete + Compact (exercises BatchDeleter on Floci DeleteObjects)
		require.NoError(t, coldTier1.Delete(ctx, "floci-key-1"))
		require.NoError(t, coldTier1.Close())

		compactTier1 := objectstore.New(backend, logger,
			objectstore.WithDir(t.TempDir()),
			objectstore.WithPrefix("e2e/floci"),
		)
		defer compactTier1.Close()
		stats, err := compactTier1.Compact(ctx, 0)
		require.NoError(t, err)
		require.Zero(t, stats.Failed)
	})
}
