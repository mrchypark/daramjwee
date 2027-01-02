package gcs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
)

const (
	defaultSingleShotThreshold    = 16 << 20 // 16 MiB
	defaultChunkSize              = 16 << 20 // 16 MiB (multiple of 256 KiB)
	defaultBatchDeleteConcurrency = 32
)

// Config configures the native Google Cloud Storage Backend.
type Config struct {
	Bucket string
	// UseGRPC enables the GCS gRPC client (DirectPath-capable on GCP) for lower latency
	// and higher throughput over multiplexed HTTP/2 streams.
	UseGRPC bool
	// Endpoint optionally overrides the GCS API endpoint (e.g. fake-gcs-server emulator).
	Endpoint string
	// WithoutAuthentication disables Google ADC (useful for emulators / public buckets).
	WithoutAuthentication bool
	// ReadCompressed sets ObjectHandle.ReadCompressed(true) to avoid transparent gzip
	// decompression overhead on cache payloads. Defaults to true unless DisableReadCompressed is set.
	DisableReadCompressed bool

	// SingleShotThreshold is the maximum known payload size (bytes) uploaded with
	// Writer.ChunkSize = 0 (single-shot multipart/media upload, saving 1 full RTT).
	// Defaults to 16 MiB.
	SingleShotThreshold int64
	// ChunkSize is the resumable upload chunk size for large or unknown-size streams.
	// Defaults to 16 MiB.
	ChunkSize int
	// BatchDeleteConcurrency bounds parallel deletes in DeleteBatch. Defaults to 32.
	BatchDeleteConcurrency int

	// Client optionally supplies a pre-configured *storage.Client.
	Client *storage.Client
	// ClientOptions appends extra Google API client options (e.g. credentials, HTTP client).
	ClientOptions []option.ClientOption
}

// Backend is an optimized native cloud.google.com/go/storage implementation of
// objectstore.Backend and objectstore.BatchDeleter.
type Backend struct {
	client                 *storage.Client
	bucket                 *storage.BucketHandle
	ownsClient             bool
	singleShotThreshold    int64
	chunkSize              int
	readCompressed         bool
	batchDeleteConcurrency int
}

var (
	_ objectstore.Backend      = (*Backend)(nil)
	_ objectstore.BatchDeleter = (*Backend)(nil)
)

// NewOptimizedHTTPClient returns an http.Client tuned for GCS JSON API workloads.
func NewOptimizedHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   10 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          256,
			MaxIdleConnsPerHost:   128,
			MaxConnsPerHost:       256,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			WriteBufferSize:       64 << 10,
			ReadBufferSize:        64 << 10,
			DisableCompression:    true,
		},
	}
}

// New creates a native GCS Backend from cfg.
func New(ctx context.Context, cfg Config) (*Backend, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("objectstore/gcs: bucket is required")
	}

	singleShot := cfg.SingleShotThreshold
	if singleShot <= 0 {
		singleShot = defaultSingleShotThreshold
	}
	chunkSize := cfg.ChunkSize
	if chunkSize <= 0 {
		chunkSize = defaultChunkSize
	}
	delConc := cfg.BatchDeleteConcurrency
	if delConc <= 0 {
		delConc = defaultBatchDeleteConcurrency
	}

	client := cfg.Client
	ownsClient := false
	if client == nil {
		opts := make([]option.ClientOption, 0, len(cfg.ClientOptions)+3)
		if cfg.Endpoint != "" {
			opts = append(opts, option.WithEndpoint(cfg.Endpoint))
		}
		if cfg.WithoutAuthentication {
			opts = append(opts, option.WithoutAuthentication())
			if !cfg.UseGRPC {
				opts = append(opts, option.WithHTTPClient(NewOptimizedHTTPClient()))
			}
		}
		opts = append(opts, cfg.ClientOptions...)

		var err error
		if cfg.UseGRPC {
			client, err = storage.NewGRPCClient(ctx, opts...)
		} else {
			client, err = storage.NewClient(ctx, opts...)
		}
		if err != nil {
			return nil, fmt.Errorf("objectstore/gcs: create client: %w", err)
		}
		ownsClient = true
	}

	return &Backend{
		client:                 client,
		bucket:                 client.Bucket(cfg.Bucket),
		ownsClient:             ownsClient,
		singleShotThreshold:    singleShot,
		chunkSize:              chunkSize,
		readCompressed:         !cfg.DisableReadCompressed,
		batchDeleteConcurrency: delConc,
	}, nil
}

func (b *Backend) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	obj := b.bucket.Object(name)
	if b.readCompressed {
		obj = obj.ReadCompressed(true)
	}
	r, err := obj.NewReader(ctx)
	if err != nil {
		return nil, b.wrapErr(err)
	}
	return r, nil
}

func (b *Backend) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	if off < 0 {
		return nil, fmt.Errorf("objectstore/gcs: negative offset %d", off)
	}
	if length == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	obj := b.bucket.Object(name)
	if b.readCompressed {
		obj = obj.ReadCompressed(true)
	}
	r, err := obj.NewRangeReader(ctx, off, length)
	if err != nil {
		return nil, b.wrapErr(err)
	}
	return r, nil
}

func (b *Backend) Upload(ctx context.Context, name string, r io.Reader, opts ...objectstore.UploadOption) error {
	cfg := objectstore.ResolveUploadConfig(opts...)

	obj := b.bucket.Object(name)
	if cfg.IfNotExists {
		obj = obj.If(storage.Conditions{DoesNotExist: true})
	} else if cfg.IfMatch != nil {
		if cfg.IfMatch.Type != objectstore.VersionGeneration {
			return fmt.Errorf("%w: gcs requires generation version", objectstore.ErrConditionNotMet)
		}
		gen, err := strconv.ParseInt(cfg.IfMatch.Value, 10, 64)
		if err != nil {
			return fmt.Errorf("%w: invalid gcs generation %q: %w", objectstore.ErrConditionNotMet, cfg.IfMatch.Value, err)
		}
		obj = obj.If(storage.Conditions{GenerationMatch: gen})
	}

	w := obj.NewWriter(ctx)
	if cfg.ContentType != "" {
		w.ContentType = cfg.ContentType
	}
	if cfg.HasCRC32C {
		w.CRC32C = cfg.CRC32C
		w.SendCRC32C = true
	}

	// Single-shot upload (ChunkSize = 0) eliminates the resumable upload handshake RTT
	// for small and medium payloads whose size is known.
	if cfg.ContentSize >= 0 && cfg.ContentSize <= b.singleShotThreshold {
		w.ChunkSize = 0
	} else {
		w.ChunkSize = b.chunkSize
	}

	if _, err := io.Copy(w, r); err != nil {
		_ = w.Close()
		return b.wrapErr(err)
	}
	if err := w.Close(); err != nil {
		return b.wrapErr(err)
	}
	return nil
}

func (b *Backend) Delete(ctx context.Context, name string) error {
	if err := b.bucket.Object(name).Delete(ctx); err != nil {
		return b.wrapErr(err)
	}
	return nil
}

// DeleteBatch runs bounded parallel deletes over GCS's multiplexed HTTP/2 or gRPC pool.
func (b *Backend) DeleteBatch(ctx context.Context, names []string) (map[string]error, error) {
	if len(names) == 0 {
		return nil, nil
	}
	workers := min(b.batchDeleteConcurrency, len(names))
	jobs := make(chan string, len(names))
	for _, name := range names {
		jobs <- name
	}
	close(jobs)

	var (
		mu     sync.Mutex
		failed map[string]error
		wg     sync.WaitGroup
	)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for name := range jobs {
				if err := ctx.Err(); err != nil {
					mu.Lock()
					if failed == nil {
						failed = make(map[string]error)
					}
					failed[name] = err
					mu.Unlock()
					continue
				}
				if err := b.bucket.Object(name).Delete(ctx); err != nil && !b.IsNotFound(err) {
					mu.Lock()
					if failed == nil {
						failed = make(map[string]error)
					}
					failed[name] = b.wrapErr(err)
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	return failed, nil
}

func (b *Backend) Attributes(ctx context.Context, name string) (objectstore.ObjectAttrs, error) {
	attrs, err := b.bucket.Object(name).Attrs(ctx)
	if err != nil {
		return objectstore.ObjectAttrs{}, b.wrapErr(err)
	}
	return objectstore.ObjectAttrs{
		Size:         attrs.Size,
		LastModified: attrs.Updated,
		Version: &objectstore.ObjectVersion{
			Type:  objectstore.VersionGeneration,
			Value: strconv.FormatInt(attrs.Generation, 10),
		},
	}, nil
}

func (b *Backend) Iter(ctx context.Context, prefix string, fn func(name string) error) error {
	// ProjectionNoACL omits ACL metadata to shrink list responses and reduce latency.
	it := b.bucket.Objects(ctx, &storage.Query{
		Prefix:     prefix,
		Projection: storage.ProjectionNoACL,
	})
	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			return nil
		}
		if err != nil {
			return b.wrapErr(err)
		}
		if err := fn(attrs.Name); err != nil {
			return err
		}
	}
}

func (b *Backend) IsNotFound(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, objectstore.ErrNotFound) || errors.Is(err, storage.ErrObjectNotExist) {
		return true
	}
	var gErr *googleapi.Error
	if errors.As(err, &gErr) && gErr.Code == http.StatusNotFound {
		return true
	}
	if st, ok := status.FromError(err); ok && st.Code() == codes.NotFound {
		return true
	}
	return false
}

func (b *Backend) IsConditionNotMet(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, objectstore.ErrConditionNotMet) {
		return true
	}
	var gErr *googleapi.Error
	if errors.As(err, &gErr) && gErr.Code == http.StatusPreconditionFailed {
		return true
	}
	if st, ok := status.FromError(err); ok && st.Code() == codes.FailedPrecondition {
		return true
	}
	return false
}

func (b *Backend) Close() error {
	if b.ownsClient && b.client != nil {
		return b.client.Close()
	}
	return nil
}

func (b *Backend) wrapErr(err error) error {
	if err == nil {
		return nil
	}
	if b.IsNotFound(err) {
		return fmt.Errorf("%w: %w", objectstore.ErrNotFound, err)
	}
	if b.IsConditionNotMet(err) {
		return fmt.Errorf("%w: %w", objectstore.ErrConditionNotMet, err)
	}
	return err
}
