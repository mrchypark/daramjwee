package s3

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
)

const (
	defaultSingleShotThreshold = 16 << 20 // 16 MiB
	defaultPartSize            = 8 << 20  // 8 MiB
	minPartSize                = 5 << 20  // S3 minimum multipart part size (5 MiB)
	defaultUploadConcurrency   = 8
	maxDeleteBatchSize         = 1000 // S3 DeleteObjects API limit
)

// Config configures the native AWS S3 / S3-compatible (MinIO, R2, Tigris) Backend.
type Config struct {
	Bucket          string
	Region          string
	Endpoint        string
	AccessKey       string
	SecretKey       string
	SessionToken    string
	UsePathStyle    bool
	DisableChecksum bool

	// SingleShotThreshold is the maximum known payload size (in bytes) sent via a
	// single PutObject call before switching to parallel multipart upload.
	// Defaults to 16 MiB.
	SingleShotThreshold int64
	// PartSize is the multipart upload part size in bytes (minimum 5 MiB).
	// Defaults to 8 MiB.
	PartSize int64
	// UploadConcurrency is the number of concurrent multipart upload workers.
	// Defaults to 8.
	UploadConcurrency int
	// UnsignedPayload skips SHA256 payload hashing on single-shot PutObject calls,
	// relying on TLS + CRC32C checksums for lower CPU overhead.
	UnsignedPayload bool

	// Client optionally supplies a pre-configured *s3.Client.
	Client *awss3.Client
	// HTTPClient optionally overrides the tuned HTTP/2 client created by New.
	HTTPClient *http.Client
}

// Backend is an optimized native AWS SDK v2 implementation of objectstore.Backend
// and objectstore.BatchDeleter.
type Backend struct {
	client              *awss3.Client
	uploader            *manager.Uploader
	bucket              string
	singleShotThreshold int64
	disableChecksum     bool
	unsignedPayload     bool
	httpClient          *http.Client
	ownsHTTPClient      bool
}

var (
	_ objectstore.Backend      = (*Backend)(nil)
	_ objectstore.BatchDeleter = (*Backend)(nil)
)

// NewOptimizedHTTPClient returns an http.Client tuned for high-throughput,
// low-latency object storage I/O (HTTP/2, large socket buffers, generous pooling,
// and disabled transparent gzip decompression).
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

// New creates a native S3 Backend from cfg.
func New(ctx context.Context, cfg Config) (*Backend, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("objectstore/s3: bucket is required")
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

		loadOpts := []func(*awsconfig.LoadOptions) error{
			awsconfig.WithHTTPClient(httpClient),
		}
		if cfg.Region != "" {
			loadOpts = append(loadOpts, awsconfig.WithRegion(cfg.Region))
		}
		if cfg.AccessKey != "" || cfg.SecretKey != "" {
			loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, cfg.SessionToken),
			))
		}
		awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
		if err != nil {
			return nil, fmt.Errorf("objectstore/s3: load aws config: %w", err)
		}

		client = awss3.NewFromConfig(awsCfg, func(o *awss3.Options) {
			if cfg.Endpoint != "" {
				o.BaseEndpoint = aws.String(cfg.Endpoint)
			}
			o.UsePathStyle = cfg.UsePathStyle
			if cfg.DisableChecksum {
				o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
				o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
			}
		})
	}

	uploader := manager.NewUploader(client, func(u *manager.Uploader) {
		u.PartSize = partSize
		u.Concurrency = concurrency
		u.BufferProvider = manager.NewBufferedReadSeekerWriteToPool(int(partSize))
	})

	return &Backend{
		client:              client,
		uploader:            uploader,
		bucket:              cfg.Bucket,
		singleShotThreshold: singleShot,
		disableChecksum:     cfg.DisableChecksum,
		unsignedPayload:     cfg.UnsignedPayload,
		httpClient:          httpClient,
		ownsHTTPClient:      ownsHTTPClient,
	}, nil
}

func (b *Backend) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	out, err := b.client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(name),
	})
	if err != nil {
		return nil, b.wrapErr(err)
	}
	return out.Body, nil
}

func (b *Backend) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	if off < 0 {
		return nil, fmt.Errorf("objectstore/s3: negative offset %d", off)
	}
	var rangeHeader string
	if length < 0 {
		rangeHeader = fmt.Sprintf("bytes=%d-", off)
	} else if length == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	} else {
		rangeHeader = fmt.Sprintf("bytes=%d-%d", off, off+length-1)
	}

	out, err := b.client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(name),
		Range:  aws.String(rangeHeader),
	})
	if err != nil {
		return nil, b.wrapErr(err)
	}
	return out.Body, nil
}

func (b *Backend) Upload(ctx context.Context, name string, r io.Reader, opts ...objectstore.UploadOption) error {
	cfg := objectstore.ResolveUploadConfig(opts...)

	input := &awss3.PutObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(name),
		Body:   r,
	}
	if cfg.ContentType != "" {
		input.ContentType = aws.String(cfg.ContentType)
	}
	if cfg.IfNotExists {
		input.IfNoneMatch = aws.String("*")
	} else if cfg.IfMatch != nil {
		if cfg.IfMatch.Type != objectstore.VersionETag {
			return fmt.Errorf("%w: s3 requires ETag version", objectstore.ErrConditionNotMet)
		}
		input.IfMatch = aws.String(cfg.IfMatch.Value)
	}

	if !b.disableChecksum {
		if cfg.HasCRC32C {
			var buf [4]byte
			binary.BigEndian.PutUint32(buf[:], cfg.CRC32C)
			input.ChecksumAlgorithm = types.ChecksumAlgorithmCrc32c
			input.ChecksumCRC32C = aws.String(base64.StdEncoding.EncodeToString(buf[:]))
		} else {
			input.ChecksumAlgorithm = types.ChecksumAlgorithmCrc32c
		}
	}

	// Fast path: single-shot PutObject when payload size is known and within threshold.
	if cfg.ContentSize >= 0 && cfg.ContentSize <= b.singleShotThreshold {
		if _, seekable := r.(io.ReadSeeker); !seekable {
			buf := make([]byte, 0, cfg.ContentSize)
			rawBuf := bytes.NewBuffer(buf)
			if _, err := io.Copy(rawBuf, r); err != nil {
				return err
			}
			data := rawBuf.Bytes()
			input.Body = bytes.NewReader(data)
			input.ContentLength = aws.Int64(int64(len(data)))
			if !b.disableChecksum && !cfg.HasCRC32C {
				var cbuf [4]byte
				binary.BigEndian.PutUint32(cbuf[:], crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)))
				input.ChecksumAlgorithm = types.ChecksumAlgorithmCrc32c
				input.ChecksumCRC32C = aws.String(base64.StdEncoding.EncodeToString(cbuf[:]))
			}
		} else {
			input.ContentLength = aws.Int64(cfg.ContentSize)
		}
		var callOpts []func(*awss3.Options)
		if b.unsignedPayload {
			callOpts = append(callOpts, awss3.WithAPIOptions(v4.SwapComputePayloadSHA256ForUnsignedPayloadMiddleware))
		}
		if _, err := b.client.PutObject(ctx, input, callOpts...); err != nil {
			return b.wrapErr(err)
		}
		return nil
	}

	// Large or unknown-size stream: parallel multipart upload with pooled buffers.
	if _, err := b.uploader.Upload(ctx, input); err != nil {
		return b.wrapErr(err)
	}
	return nil
}

func (b *Backend) Delete(ctx context.Context, name string) error {
	_, err := b.client.DeleteObject(ctx, &awss3.DeleteObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(name),
	})
	if err != nil {
		return b.wrapErr(err)
	}
	return nil
}

// DeleteBatch uses S3's native DeleteObjects API in chunks of up to 1,000 keys per request.
func (b *Backend) DeleteBatch(ctx context.Context, names []string) (map[string]error, error) {
	if len(names) == 0 {
		return nil, nil
	}
	var failed map[string]error
	for start := 0; start < len(names); start += maxDeleteBatchSize {
		end := min(start+maxDeleteBatchSize, len(names))
		objs := make([]types.ObjectIdentifier, 0, end-start)
		for _, name := range names[start:end] {
			objs = append(objs, types.ObjectIdentifier{Key: aws.String(name)})
		}
		out, err := b.client.DeleteObjects(ctx, &awss3.DeleteObjectsInput{
			Bucket: aws.String(b.bucket),
			Delete: &types.Delete{
				Objects: objs,
				Quiet:   aws.Bool(true),
			},
		})
		if err != nil {
			return failed, err
		}
		for _, delErr := range out.Errors {
			code := aws.ToString(delErr.Code)
			if code == "NoSuchKey" {
				continue
			}
			if failed == nil {
				failed = make(map[string]error)
			}
			key := aws.ToString(delErr.Key)
			failed[key] = fmt.Errorf("objectstore/s3: delete %q: %s (%s)", key, code, aws.ToString(delErr.Message))
		}
	}
	return failed, nil
}

func (b *Backend) Attributes(ctx context.Context, name string) (objectstore.ObjectAttrs, error) {
	out, err := b.client.HeadObject(ctx, &awss3.HeadObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(name),
	})
	if err != nil {
		return objectstore.ObjectAttrs{}, b.wrapErr(err)
	}
	attrs := objectstore.ObjectAttrs{
		Size: aws.ToInt64(out.ContentLength),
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
	paginator := awss3.NewListObjectsV2Paginator(b.client, &awss3.ListObjectsV2Input{
		Bucket:  aws.String(b.bucket),
		Prefix:  aws.String(prefix),
		MaxKeys: aws.Int32(1000),
	})
	for paginator.HasMorePages() {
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
	var noSuchKey *types.NoSuchKey
	if errors.As(err, &noSuchKey) {
		return true
	}
	var notFound *types.NotFound
	if errors.As(err, &notFound) {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound", "404":
			return true
		}
	}
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusNotFound {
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
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code := apiErr.ErrorCode()
		if code == "PreconditionFailed" || code == "ConditionalRequestConflict" || strings.Contains(code, "Precondition") {
			return true
		}
	}
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) {
		sc := respErr.HTTPStatusCode()
		if sc == http.StatusPreconditionFailed || sc == http.StatusConflict {
			return true
		}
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
