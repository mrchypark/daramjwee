package oss

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	alioss "github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
)

const (
	defaultSingleShotThreshold = 16 << 20 // 16 MiB
	defaultPartSize            = 8 << 20  // 8 MiB
	minPartSize                = 100 << 10
	defaultUploadConcurrency   = 8
	maxDeleteBatchSize         = 1000 // Alibaba OSS DeleteMultipleObjects limit
)

// Config configures the native Alibaba Cloud OSS Backend.
type Config struct {
	Bucket          string
	Region          string
	Endpoint        string
	AccessKeyID     string
	AccessKeySecret string
	SecurityToken   string
	UsePathStyle    bool
	DisableCRC64    bool

	// SingleShotThreshold is the maximum known payload size (bytes) sent via a single
	// PutObject request before switching to parallel multipart upload. Defaults to 16 MiB.
	SingleShotThreshold int64
	// PartSize is the multipart upload part size in bytes. Defaults to 8 MiB.
	PartSize int64
	// UploadConcurrency is the number of concurrent multipart upload workers. Defaults to 8.
	UploadConcurrency int

	// Client optionally supplies a pre-configured *oss.Client.
	Client *alioss.Client
	// HTTPClient optionally overrides the tuned HTTP/2 client created by New.
	HTTPClient *http.Client
}

// Backend is an optimized native Alibaba Cloud OSS SDK v2 implementation of
// objectstore.Backend and objectstore.BatchDeleter.
type Backend struct {
	client              *alioss.Client
	uploader            *alioss.Uploader
	bucket              string
	singleShotThreshold int64
	httpClient          *http.Client
	ownsHTTPClient      bool
}

var (
	_ objectstore.Backend      = (*Backend)(nil)
	_ objectstore.BatchDeleter = (*Backend)(nil)
)

// NewOptimizedHTTPClient returns an http.Client tuned for Alibaba Cloud OSS workloads.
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

// New creates a native Alibaba Cloud OSS Backend from cfg.
func New(_ context.Context, cfg Config) (*Backend, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("objectstore/oss: bucket is required")
	}

	singleShot := cfg.SingleShotThreshold
	if singleShot <= 0 {
		singleShot = defaultSingleShotThreshold
	}
	partSize := cfg.PartSize
	if partSize < minPartSize {
		partSize = defaultPartSize
	}
	concurrency := cfg.UploadConcurrency
	if concurrency <= 0 {
		concurrency = defaultUploadConcurrency
	}

	client := cfg.Client
	httpClient := cfg.HTTPClient
	ownsHTTPClient := false
	if client == nil {
		if httpClient == nil {
			httpClient = NewOptimizedHTTPClient()
			ownsHTTPClient = true
		}

		ossCfg := alioss.LoadDefaultConfig().
			WithHttpClient(httpClient).
			WithUsePathStyle(cfg.UsePathStyle)
		if cfg.Region != "" {
			ossCfg = ossCfg.WithRegion(cfg.Region)
		}
		if cfg.Endpoint != "" {
			ossCfg = ossCfg.WithEndpoint(cfg.Endpoint)
		}
		if cfg.AccessKeyID != "" || cfg.AccessKeySecret != "" {
			ossCfg = ossCfg.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.AccessKeySecret, cfg.SecurityToken),
			)
		} else {
			ossCfg = ossCfg.WithCredentialsProvider(credentials.NewEnvironmentVariableCredentialsProvider())
		}
		if cfg.DisableCRC64 {
			ossCfg = ossCfg.WithDisableUploadCRC64Check(true).WithDisableDownloadCRC64Check(true)
		}
		client = alioss.NewClient(ossCfg)
	}

	uploader := alioss.NewUploader(client, func(u *alioss.UploaderOptions) {
		u.PartSize = partSize
		u.ParallelNum = concurrency
	})

	return &Backend{
		client:              client,
		uploader:            uploader,
		bucket:              cfg.Bucket,
		singleShotThreshold: singleShot,
		httpClient:          httpClient,
		ownsHTTPClient:      ownsHTTPClient,
	}, nil
}

func (b *Backend) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	out, err := b.client.GetObject(ctx, &alioss.GetObjectRequest{
		Bucket: alioss.Ptr(b.bucket),
		Key:    alioss.Ptr(name),
	})
	if err != nil {
		return nil, b.wrapErr(err)
	}
	return out.Body, nil
}

func (b *Backend) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	if off < 0 {
		return nil, fmt.Errorf("objectstore/oss: negative offset %d", off)
	}
	if length == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	var rangeHeader string
	if length < 0 {
		rangeHeader = fmt.Sprintf("bytes=%d-", off)
	} else {
		rangeHeader = fmt.Sprintf("bytes=%d-%d", off, off+length-1)
	}
	out, err := b.client.GetObject(ctx, &alioss.GetObjectRequest{
		Bucket: alioss.Ptr(b.bucket),
		Key:    alioss.Ptr(name),
		Range:  alioss.Ptr(rangeHeader),
	})
	if err != nil {
		return nil, b.wrapErr(err)
	}
	return out.Body, nil
}

func (b *Backend) Upload(ctx context.Context, name string, r io.Reader, opts ...objectstore.UploadOption) error {
	cfg := objectstore.ResolveUploadConfig(opts...)

	req := &alioss.PutObjectRequest{
		Bucket: alioss.Ptr(b.bucket),
		Key:    alioss.Ptr(name),
		Body:   r,
	}
	if cfg.ContentType != "" {
		req.ContentType = alioss.Ptr(cfg.ContentType)
	}
	if cfg.IfNotExists {
		req.ForbidOverwrite = alioss.Ptr("true")
	} else if cfg.IfMatch != nil {
		if cfg.IfMatch.Type != objectstore.VersionETag {
			return fmt.Errorf("%w: oss requires ETag version", objectstore.ErrConditionNotMet)
		}
		if req.Headers == nil {
			req.Headers = make(map[string]string, 1)
		}
		req.Headers["If-Match"] = cfg.IfMatch.Value
	}

	// Fast path: single-shot PutObject when payload size is known and within threshold.
	if cfg.ContentSize >= 0 && cfg.ContentSize <= b.singleShotThreshold {
		req.ContentLength = alioss.Ptr(cfg.ContentSize)
		if _, err := b.client.PutObject(ctx, req); err != nil {
			return b.wrapErr(err)
		}
		return nil
	}

	// Large or unknown-size stream: parallel multipart upload.
	if _, err := b.uploader.UploadFrom(ctx, req, r); err != nil {
		return b.wrapErr(err)
	}
	return nil
}

func (b *Backend) Delete(ctx context.Context, name string) error {
	_, err := b.client.DeleteObject(ctx, &alioss.DeleteObjectRequest{
		Bucket: alioss.Ptr(b.bucket),
		Key:    alioss.Ptr(name),
	})
	return b.wrapErr(err)
}

// DeleteBatch uses Alibaba OSS's native DeleteMultipleObjects API in chunks of up to 1,000 keys.
func (b *Backend) DeleteBatch(ctx context.Context, names []string) (map[string]error, error) {
	if len(names) == 0 {
		return nil, nil
	}
	for start := 0; start < len(names); start += maxDeleteBatchSize {
		end := min(start+maxDeleteBatchSize, len(names))
		objs := make([]alioss.DeleteObject, 0, end-start)
		for _, name := range names[start:end] {
			objs = append(objs, alioss.DeleteObject{Key: alioss.Ptr(name)})
		}
		_, err := b.client.DeleteMultipleObjects(ctx, &alioss.DeleteMultipleObjectsRequest{
			Bucket:  alioss.Ptr(b.bucket),
			Objects: objs,
			Quiet:   true,
		})
		if err != nil {
			return nil, b.wrapErr(err)
		}
	}
	return nil, nil
}

func (b *Backend) Attributes(ctx context.Context, name string) (objectstore.ObjectAttrs, error) {
	out, err := b.client.HeadObject(ctx, &alioss.HeadObjectRequest{
		Bucket: alioss.Ptr(b.bucket),
		Key:    alioss.Ptr(name),
	})
	if err != nil {
		return objectstore.ObjectAttrs{}, b.wrapErr(err)
	}
	attrs := objectstore.ObjectAttrs{
		Size: out.ContentLength,
	}
	if out.LastModified != nil {
		attrs.LastModified = *out.LastModified
	}
	if out.ETag != nil && *out.ETag != "" {
		attrs.Version = &objectstore.ObjectVersion{
			Type:  objectstore.VersionETag,
			Value: *out.ETag,
		}
	}
	return attrs, nil
}

func (b *Backend) Iter(ctx context.Context, prefix string, fn func(name string) error) error {
	paginator := b.client.NewListObjectsV2Paginator(&alioss.ListObjectsV2Request{
		Bucket:  alioss.Ptr(b.bucket),
		Prefix:  alioss.Ptr(prefix),
		MaxKeys: 1000,
	})
	for paginator.HasNext() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return b.wrapErr(err)
		}
		for _, obj := range page.Contents {
			if obj.Key == nil {
				continue
			}
			if err := fn(*obj.Key); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *Backend) IsNotFound(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, objectstore.ErrNotFound) {
		return true
	}
	var svcErr *alioss.ServiceError
	if errors.As(err, &svcErr) {
		return svcErr.StatusCode == http.StatusNotFound || svcErr.Code == "NoSuchKey" || svcErr.Code == "NoSuchBucket"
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
	var svcErr *alioss.ServiceError
	if errors.As(err, &svcErr) {
		return svcErr.StatusCode == http.StatusPreconditionFailed ||
			svcErr.StatusCode == http.StatusConflict ||
			svcErr.Code == "PreconditionFailed" ||
			svcErr.Code == "FileAlreadyExists" ||
			strings.Contains(svcErr.Code, "Precondition")
	}
	return false
}

func (b *Backend) Close() error {
	if b.ownsHTTPClient && b.httpClient != nil {
		b.httpClient.CloseIdleConnections()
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
