package objectstore

import (
	"context"
	"errors"
	"io"
	"time"
)

var (
	// ErrNotFound indicates the requested object does not exist.
	ErrNotFound = errors.New("objectstore: object not found")
	// ErrConditionNotMet indicates a conditional upload (IfNotExists or IfMatch)
	// failed because the remote object state did not match the precondition.
	ErrConditionNotMet = errors.New("objectstore: upload precondition failed")
)

// VersionType identifies the conditional-write versioning mechanism used by a Backend.
type VersionType int

const (
	VersionNone VersionType = iota
	// VersionETag uses HTTP ETag values (S3, Azure Blob, Alibaba OSS, MemBackend).
	VersionETag
	// VersionGeneration uses numeric object generation values (Google Cloud Storage).
	VersionGeneration
)

// ObjectVersion identifies a specific remote object version for If-Match CAS uploads.
type ObjectVersion struct {
	Type  VersionType
	Value string
}

// ObjectAttrs holds remote object metadata returned by Backend.Attributes.
type ObjectAttrs struct {
	Size         int64
	LastModified time.Time
	Version      *ObjectVersion
}

// UploadConfig holds resolved options for a Backend.Upload call.
// Provider implementations should call ResolveUploadConfig(opts) to inspect it.
type UploadConfig struct {
	IfNotExists bool
	IfMatch     *ObjectVersion
	// ContentSize is the exact byte length of the upload stream if known, or -1 if unknown.
	// Providing ContentSize enables single-shot zero-buffering PUT requests on S3, GCS,
	// Azure Blob, and Alibaba OSS instead of falling back to multipart/resumable sessions.
	ContentSize int64
	ContentType string
	CRC32C      uint32
	HasCRC32C   bool
}

// UploadOption configures a single Backend.Upload call.
type UploadOption func(*UploadConfig)

// ResolveUploadConfig builds an UploadConfig from functional options.
func ResolveUploadConfig(opts ...UploadOption) UploadConfig {
	cfg := UploadConfig{ContentSize: -1}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// WithIfNotExists requires that the target object does not already exist.
func WithIfNotExists() UploadOption {
	return func(cfg *UploadConfig) {
		cfg.IfNotExists = true
		cfg.IfMatch = nil
	}
}

// WithIfMatch requires that the target object matches the specified version.
func WithIfMatch(version *ObjectVersion) UploadOption {
	return func(cfg *UploadConfig) {
		cfg.IfNotExists = false
		if version != nil {
			copied := *version
			cfg.IfMatch = &copied
		} else {
			cfg.IfMatch = nil
		}
	}
}

// WithContentSize supplies the exact byte length of the upload payload when known.
func WithContentSize(size int64) UploadOption {
	return func(cfg *UploadConfig) {
		if size >= 0 {
			cfg.ContentSize = size
		}
	}
}

// WithContentType sets the Content-Type metadata on the uploaded object.
func WithContentType(contentType string) UploadOption {
	return func(cfg *UploadConfig) {
		cfg.ContentType = contentType
	}
}

// WithCRC32C supplies a precomputed Castagnoli CRC32C checksum for end-to-end validation.
func WithCRC32C(checksum uint32) UploadOption {
	return func(cfg *UploadConfig) {
		cfg.CRC32C = checksum
		cfg.HasCRC32C = true
	}
}

// Backend is the provider-agnostic object storage interface required by Store.
// Implementations MUST support both WithIfNotExists and WithIfMatch conditional
// uploads and return errors matching IsNotFound / IsConditionNotMet (or wrapping
// ErrNotFound / ErrConditionNotMet).
type Backend interface {
	// Get opens a stream for the full object at name.
	Get(ctx context.Context, name string) (io.ReadCloser, error)
	// GetRange opens a stream for up to length bytes starting at off.
	// If length < 0, the range extends to the end of the object.
	GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error)
	// Upload writes the contents of r to name, honoring any UploadOptions.
	Upload(ctx context.Context, name string, r io.Reader, opts ...UploadOption) error
	// Delete removes the object at name.
	Delete(ctx context.Context, name string) error
	// Attributes returns size, modification time, and conditional version for name.
	Attributes(ctx context.Context, name string) (ObjectAttrs, error)
	// Iter recursively visits every object name whose key starts with prefix.
	Iter(ctx context.Context, prefix string, fn func(name string) error) error
	// IsNotFound reports whether err represents a missing object.
	IsNotFound(err error) bool
	// IsConditionNotMet reports whether err represents a failed conditional upload.
	IsConditionNotMet(err error) bool
	// Close releases any underlying client resources.
	Close() error
}

// BatchDeleter is an optional capability interface implemented by Backends that
// support native or concurrent bulk deletion (e.g. S3 DeleteObjects, OSS
// DeleteMultipleObjects, or bounded parallel HTTP/2 deletes on GCS/Azure).
// Store.Compact automatically uses BatchDeleter when available.
type BatchDeleter interface {
	// DeleteBatch deletes all objects in names.
	// Missing objects MUST be treated as succeeded (not returned in failed).
	// Returns a map of object name -> error for any objects that failed to delete.
	DeleteBatch(ctx context.Context, names []string) (failed map[string]error, err error)
}

// ConditionalCapabilityChecker is an optional interface for Backends whose
// conditional upload support can vary at runtime (e.g. test doubles or custom adapters).
// Backends that do not implement this interface are assumed to support both
// WithIfNotExists and WithIfMatch.
type ConditionalCapabilityChecker interface {
	SupportsConditionalUploads() bool
}
