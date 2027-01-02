package azure

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
)

const (
	defaultSingleShotThreshold    = 16 << 20 // 16 MiB (Azure Put Blob supports up to 256 MiB)
	defaultBlockSize              = 8 << 20  // 8 MiB
	defaultUploadConcurrency      = 8
	defaultBatchDeleteConcurrency = 32
	maxListResults                = int32(5000) // Azure ListBlobsFlat max page size
)

// Config configures the native Azure Blob Storage Backend.
type Config struct {
	Container string
	// ConnectionString authenticates using an Azure Storage / Azurite connection string.
	ConnectionString string
	// ServiceURL + AccountName + AccountKey authenticate via Shared Key credentials.
	ServiceURL  string
	AccountName string
	AccountKey  string
	// CreateContainer attempts to create the container if it does not exist.
	CreateContainer bool

	// SingleShotThreshold is the maximum known payload size (bytes) sent via a single
	// Put Blob request before switching to parallel UploadStream. Defaults to 16 MiB.
	SingleShotThreshold int64
	// BlockSize is the block size for parallel UploadStream. Defaults to 8 MiB.
	BlockSize int64
	// UploadConcurrency is the number of parallel block upload workers. Defaults to 8.
	UploadConcurrency int
	// BatchDeleteConcurrency bounds parallel deletes in DeleteBatch. Defaults to 32.
	BatchDeleteConcurrency int

	// Client optionally supplies a pre-configured *azblob.Client.
	Client *azblob.Client
	// HTTPClient optionally overrides the tuned HTTP/2 client created by New.
	HTTPClient *http.Client
}

// Backend is an optimized native Azure Blob Storage implementation of
// objectstore.Backend and objectstore.BatchDeleter.
type Backend struct {
	client                 *azblob.Client
	containerClient        *container.Client
	singleShotThreshold    int64
	blockSize              int64
	uploadConcurrency      int
	batchDeleteConcurrency int
	httpClient             *http.Client
	ownsHTTPClient         bool
}

var (
	_ objectstore.Backend      = (*Backend)(nil)
	_ objectstore.BatchDeleter = (*Backend)(nil)
)

// NewOptimizedHTTPClient returns an http.Client tuned for Azure Blob Storage workloads.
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

// New creates a native Azure Blob Backend from cfg.
func New(ctx context.Context, cfg Config) (*Backend, error) {
	if cfg.Container == "" {
		return nil, errors.New("objectstore/azure: container is required")
	}

	singleShot := cfg.SingleShotThreshold
	if singleShot <= 0 {
		singleShot = defaultSingleShotThreshold
	}
	blockSize := cfg.BlockSize
	if blockSize <= 0 {
		blockSize = defaultBlockSize
	}
	uploadConc := cfg.UploadConcurrency
	if uploadConc <= 0 {
		uploadConc = defaultUploadConcurrency
	}
	delConc := cfg.BatchDeleteConcurrency
	if delConc <= 0 {
		delConc = defaultBatchDeleteConcurrency
	}

	client := cfg.Client
	httpClient := cfg.HTTPClient
	ownsHTTPClient := false
	if client == nil {
		if httpClient == nil {
			httpClient = NewOptimizedHTTPClient()
			ownsHTTPClient = true
		}
		clientOpts := &azblob.ClientOptions{
			ClientOptions: azcore.ClientOptions{
				Transport: httpClient,
			},
		}

		var err error
		switch {
		case cfg.ConnectionString != "":
			client, err = azblob.NewClientFromConnectionString(cfg.ConnectionString, clientOpts)
		case cfg.ServiceURL != "" && cfg.AccountName != "" && cfg.AccountKey != "":
			cred, credErr := azblob.NewSharedKeyCredential(cfg.AccountName, cfg.AccountKey)
			if credErr != nil {
				return nil, fmt.Errorf("objectstore/azure: shared key credential: %w", credErr)
			}
			client, err = azblob.NewClientWithSharedKeyCredential(cfg.ServiceURL, cred, clientOpts)
		case cfg.ServiceURL != "":
			client, err = azblob.NewClientWithNoCredential(cfg.ServiceURL, clientOpts)
		default:
			return nil, errors.New("objectstore/azure: connection string or service URL is required")
		}
		if err != nil {
			return nil, fmt.Errorf("objectstore/azure: create client: %w", err)
		}
	}

	containerClient := client.ServiceClient().NewContainerClient(cfg.Container)
	if cfg.CreateContainer {
		if _, err := containerClient.Create(ctx, nil); err != nil && !bloberror.HasCode(err, bloberror.ContainerAlreadyExists) {
			return nil, fmt.Errorf("objectstore/azure: create container %q: %w", cfg.Container, err)
		}
	}

	return &Backend{
		client:                 client,
		containerClient:        containerClient,
		singleShotThreshold:    singleShot,
		blockSize:              blockSize,
		uploadConcurrency:      uploadConc,
		batchDeleteConcurrency: delConc,
		httpClient:             httpClient,
		ownsHTTPClient:         ownsHTTPClient,
	}, nil
}

func (b *Backend) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	resp, err := b.containerClient.NewBlockBlobClient(name).DownloadStream(ctx, nil)
	if err != nil {
		return nil, b.wrapErr(err)
	}
	return resp.Body, nil
}

func (b *Backend) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	if off < 0 {
		return nil, fmt.Errorf("objectstore/azure: negative offset %d", off)
	}
	if length == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	httpRange := blob.HTTPRange{Offset: off}
	if length > 0 {
		httpRange.Count = length
	}
	resp, err := b.containerClient.NewBlockBlobClient(name).DownloadStream(ctx, &blob.DownloadStreamOptions{
		Range: httpRange,
	})
	if err != nil {
		return nil, b.wrapErr(err)
	}
	return resp.Body, nil
}

func (b *Backend) Upload(ctx context.Context, name string, r io.Reader, opts ...objectstore.UploadOption) error {
	cfg := objectstore.ResolveUploadConfig(opts...)

	var accessConds *blob.AccessConditions
	if cfg.IfNotExists {
		accessConds = &blob.AccessConditions{
			ModifiedAccessConditions: &blob.ModifiedAccessConditions{
				IfNoneMatch: to.Ptr(azcore.ETagAny),
			},
		}
	} else if cfg.IfMatch != nil {
		if cfg.IfMatch.Type != objectstore.VersionETag {
			return fmt.Errorf("%w: azure requires ETag version", objectstore.ErrConditionNotMet)
		}
		etag := azcore.ETag(cfg.IfMatch.Value)
		accessConds = &blob.AccessConditions{
			ModifiedAccessConditions: &blob.ModifiedAccessConditions{
				IfMatch: &etag,
			},
		}
	}

	var headers *blob.HTTPHeaders
	if cfg.ContentType != "" {
		headers = &blob.HTTPHeaders{
			BlobContentType: to.Ptr(cfg.ContentType),
		}
	}

	bbClient := b.containerClient.NewBlockBlobClient(name)

	// Fast path: single-shot Put Blob when payload size is known and within threshold.
	if cfg.ContentSize >= 0 && cfg.ContentSize <= b.singleShotThreshold {
		if rs, ok := r.(io.ReadSeeker); ok {
			_, err := bbClient.Upload(ctx, streaming.NopCloser(rs), &blockblob.UploadOptions{
				AccessConditions: accessConds,
				HTTPHeaders:      headers,
			})
			return b.wrapErr(err)
		}
		buf, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		_, err = bbClient.UploadBuffer(ctx, buf, &blockblob.UploadBufferOptions{
			AccessConditions: accessConds,
			HTTPHeaders:      headers,
			BlockSize:        b.blockSize,
			Concurrency:      uint16(min(b.uploadConcurrency, 65535)), //nolint:gosec // bounded
		})
		return b.wrapErr(err)
	}

	// Large or unknown-size stream: parallel block upload stream.
	_, err := bbClient.UploadStream(ctx, r, &blockblob.UploadStreamOptions{
		BlockSize:        b.blockSize,
		Concurrency:      b.uploadConcurrency,
		AccessConditions: accessConds,
		HTTPHeaders:      headers,
	})
	return b.wrapErr(err)
}

func (b *Backend) Delete(ctx context.Context, name string) error {
	_, err := b.containerClient.NewBlockBlobClient(name).Delete(ctx, nil)
	return b.wrapErr(err)
}

// DeleteBatch performs bounded parallel deletes over Azure's shared HTTP/2 connection pool.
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
				if _, err := b.containerClient.NewBlockBlobClient(name).Delete(ctx, nil); err != nil && !b.IsNotFound(err) {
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
	props, err := b.containerClient.NewBlockBlobClient(name).GetProperties(ctx, nil)
	if err != nil {
		return objectstore.ObjectAttrs{}, b.wrapErr(err)
	}
	var attrs objectstore.ObjectAttrs
	if props.ContentLength != nil {
		attrs.Size = *props.ContentLength
	}
	if props.LastModified != nil {
		attrs.LastModified = *props.LastModified
	}
	if props.ETag != nil && *props.ETag != "" {
		attrs.Version = &objectstore.ObjectVersion{
			Type:  objectstore.VersionETag,
			Value: string(*props.ETag),
		}
	}
	return attrs, nil
}

func (b *Backend) Iter(ctx context.Context, prefix string, fn func(name string) error) error {
	pager := b.containerClient.NewListBlobsFlatPager(&container.ListBlobsFlatOptions{
		Prefix:     to.Ptr(prefix),
		MaxResults: to.Ptr(maxListResults),
	})
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return b.wrapErr(err)
		}
		for _, item := range page.Segment.BlobItems {
			if item.Name == nil {
				continue
			}
			if err := fn(*item.Name); err != nil {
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
	if bloberror.HasCode(err, bloberror.BlobNotFound, bloberror.ContainerNotFound, bloberror.ResourceNotFound) {
		return true
	}
	var respErr *azcore.ResponseError
	return errors.As(err, &respErr) && respErr.StatusCode == http.StatusNotFound
}

func (b *Backend) IsConditionNotMet(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, objectstore.ErrConditionNotMet) {
		return true
	}
	if bloberror.HasCode(err, bloberror.ConditionNotMet, bloberror.BlobAlreadyExists) {
		return true
	}
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		return respErr.StatusCode == http.StatusPreconditionFailed || respErr.StatusCode == http.StatusConflict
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
