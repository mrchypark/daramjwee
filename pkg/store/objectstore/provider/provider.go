package provider

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
)

// Opener constructs an objectstore.Backend from a unified Config.
type Opener func(ctx context.Context, cfg Config) (objectstore.Backend, error)

// Config is a provider-agnostic configuration for opening an objectstore.Backend
// via build-tag-registered drivers.
//
// Enable drivers at compile time with Go build tags:
//   - objectstore_s3
//   - objectstore_gcs
//   - objectstore_azure
//   - objectstore_oss
//   - objectstore_all (enables all cloud drivers)
//
// The in-memory "mem" driver is always compiled with zero cloud SDK dependencies.
type Config struct {
	Driver                string `json:"driver" yaml:"driver"`
	Bucket                string `json:"bucket" yaml:"bucket"`
	Region                string `json:"region,omitempty" yaml:"region,omitempty"`
	Endpoint              string `json:"endpoint,omitempty" yaml:"endpoint,omitempty"`
	AccessKey             string `json:"access_key,omitempty" yaml:"access_key,omitempty"`
	SecretKey             string `json:"secret_key,omitempty" yaml:"secret_key,omitempty"`
	SessionToken          string `json:"session_token,omitempty" yaml:"session_token,omitempty"`
	UsePathStyle          bool   `json:"use_path_style,omitempty" yaml:"use_path_style,omitempty"`
	UseGRPC               bool   `json:"use_grpc,omitempty" yaml:"use_grpc,omitempty"`
	WithoutAuthentication bool   `json:"without_authentication,omitempty" yaml:"without_authentication,omitempty"`
	ConnectionString      string `json:"connection_string,omitempty" yaml:"connection_string,omitempty"`
	AccountName           string `json:"account_name,omitempty" yaml:"account_name,omitempty"`
	AccountKey            string `json:"account_key,omitempty" yaml:"account_key,omitempty"`
	CreateContainer       bool   `json:"create_container,omitempty" yaml:"create_container,omitempty"`
	DisableChecksum       bool   `json:"disable_checksum,omitempty" yaml:"disable_checksum,omitempty"`
	UnsignedPayload       bool   `json:"unsigned_payload,omitempty" yaml:"unsigned_payload,omitempty"`

	SingleShotThreshold    int64 `json:"single_shot_threshold,omitempty" yaml:"single_shot_threshold,omitempty"`
	PartSize               int64 `json:"part_size,omitempty" yaml:"part_size,omitempty"`
	UploadConcurrency      int   `json:"upload_concurrency,omitempty" yaml:"upload_concurrency,omitempty"`
	BatchDeleteConcurrency int   `json:"batch_delete_concurrency,omitempty" yaml:"batch_delete_concurrency,omitempty"`
}

var (
	registryMu sync.RWMutex
	registry   = map[string]Opener{
		"mem": func(_ context.Context, _ Config) (objectstore.Backend, error) {
			return objectstore.NewMemBackend(), nil
		},
	}
)

// Register registers a backend opener under a lowercase driver name.
func Register(driver string, fn Opener) {
	name := strings.ToLower(strings.TrimSpace(driver))
	if name == "" || fn == nil {
		return
	}
	registryMu.Lock()
	registry[name] = fn
	registryMu.Unlock()
}

// Registered returns a sorted list of driver names compiled into this binary.
func Registered() []string {
	registryMu.RLock()
	names := make([]string, 0, len(registry))
	for name := range registry {
		names = append(names, name)
	}
	registryMu.RUnlock()
	slices.Sort(names)
	return names
}

// Open opens an objectstore.Backend for cfg.Driver.
func Open(ctx context.Context, cfg Config) (objectstore.Backend, error) {
	name := strings.ToLower(strings.TrimSpace(cfg.Driver))
	if name == "" {
		return nil, fmt.Errorf("objectstore/provider: driver is required (registered: %v)", Registered())
	}
	registryMu.RLock()
	opener, ok := registry[name]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf(
			"objectstore/provider: driver %q is not enabled in this build (registered: %v; rebuild with -tags=objectstore_%s or -tags=objectstore_all)",
			name, Registered(), name,
		)
	}
	return opener(ctx, cfg)
}
