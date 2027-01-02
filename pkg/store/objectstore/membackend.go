package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type memObject struct {
	data         []byte
	version      uint64
	lastModified time.Time
}

// MemBackend is a thread-safe, zero-dependency in-memory Backend implementation
// supporting full IfNotExists / IfMatch CAS, GetRange, recursive Iter, and BatchDeleter.
type MemBackend struct {
	mu      sync.RWMutex
	objects map[string]memObject
	nextVer uint64
}

var (
	_ Backend      = (*MemBackend)(nil)
	_ BatchDeleter = (*MemBackend)(nil)
)

// NewMemBackend creates an empty in-memory Backend.
func NewMemBackend() *MemBackend {
	return &MemBackend{
		objects: make(map[string]memObject),
	}
}

func (m *MemBackend) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	obj, ok := m.objects[name]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, name)
	}
	return io.NopCloser(bytes.NewReader(obj.data)), nil
}

func (m *MemBackend) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if off < 0 {
		return nil, fmt.Errorf("objectstore: negative offset %d", off)
	}
	m.mu.RLock()
	obj, ok := m.objects[name]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, name)
	}
	size := int64(len(obj.data))
	if off >= size {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	end := size
	if length >= 0 && off+length < end {
		end = off + length
	}
	return io.NopCloser(bytes.NewReader(obj.data[off:end])), nil
}

func (m *MemBackend) Upload(ctx context.Context, name string, r io.Reader, opts ...UploadOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cfg := ResolveUploadConfig(opts...)
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	existing, exists := m.objects[name]
	if cfg.IfNotExists && exists {
		return fmt.Errorf("%w: %s already exists", ErrConditionNotMet, name)
	}
	if cfg.IfMatch != nil {
		if !exists || cfg.IfMatch.Type != VersionETag || cfg.IfMatch.Value != strconv.FormatUint(existing.version, 10) {
			return fmt.Errorf("%w: %s version mismatch", ErrConditionNotMet, name)
		}
	}

	m.nextVer++
	copied := make([]byte, len(data))
	copy(copied, data)
	m.objects[name] = memObject{
		data:         copied,
		version:      m.nextVer,
		lastModified: time.Now().UTC(),
	}
	return nil
}

func (m *MemBackend) Delete(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.objects[name]; !ok {
		return fmt.Errorf("%w: %s", ErrNotFound, name)
	}
	delete(m.objects, name)
	return nil
}

func (m *MemBackend) DeleteBatch(ctx context.Context, names []string) (map[string]error, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, name := range names {
		delete(m.objects, name)
	}
	return nil, nil
}

// Exists reports whether an object exists at name.
func (m *MemBackend) Exists(ctx context.Context, name string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.RLock()
	_, ok := m.objects[name]
	m.mu.RUnlock()
	return ok, nil
}

func (m *MemBackend) Attributes(ctx context.Context, name string) (ObjectAttrs, error) {
	if err := ctx.Err(); err != nil {
		return ObjectAttrs{}, err
	}
	m.mu.RLock()
	obj, ok := m.objects[name]
	m.mu.RUnlock()
	if !ok {
		return ObjectAttrs{}, fmt.Errorf("%w: %s", ErrNotFound, name)
	}
	return ObjectAttrs{
		Size:         int64(len(obj.data)),
		LastModified: obj.lastModified,
		Version: &ObjectVersion{
			Type:  VersionETag,
			Value: strconv.FormatUint(obj.version, 10),
		},
	}, nil
}

func (m *MemBackend) Iter(ctx context.Context, prefix string, fn func(name string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.RLock()
	names := make([]string, 0, len(m.objects))
	for name := range m.objects {
		if strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}
	m.mu.RUnlock()

	slices.Sort(names)
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(name); err != nil {
			return err
		}
	}
	return nil
}

func (m *MemBackend) IsNotFound(err error) bool {
	return errors.Is(err, ErrNotFound)
}

func (m *MemBackend) IsConditionNotMet(err error) bool {
	return errors.Is(err, ErrConditionNotMet)
}

func (m *MemBackend) Close() error {
	return nil
}
