package filestore

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/goccy/go-json"

	"github.com/mrchypark/daramjwee"
)

// FileStore is a disk-based implementation of the daramjwee.Store.
type FileStore struct {
	baseDir      string
	logger       log.Logger
	lockManager  *FileLockManager
	useCopyWrite bool // useCopyWrite, if true, uses a copy-based write strategy instead of atomic rename.

	generationMu  sync.Mutex
	generations   map[string]uint64
	activeWriters map[string]int
	generationSeq atomic.Uint64

	// Policy-related fields
	mu                  sync.RWMutex
	capacity            int64 // Capacity in bytes (0 means unlimited)
	currentSize         int64 // Current total size of stored files in bytes
	policy              daramjwee.EvictionPolicy
	fileSizes           map[string]int64  // Track file sizes for eviction
	residentGenerations map[string]uint64 // Guarded by mu, retained only for resident keys.
}

var (
	_ daramjwee.TierValidator = (*FileStore)(nil)
	_ daramjwee.StagingStore  = (*FileStore)(nil)

	// ErrGenerationSuperseded is returned by a staged write's Commit when a newer
	// write has already committed for the same key, making this write's data
	// obsolete. Callers can use errors.Is to recognize a lost generation.
	ErrGenerationSuperseded = errors.New("filestore: write superseded by newer generation")
)

const (
	encodedKeyPrefix      = "b64_"
	hashedKeyPrefix       = "sha256_"
	maxEncodedKeyFilename = 255
	encodedKeyDir         = "__encoded__"
)

type dataPathCandidate struct {
	path      string
	isLegacy  bool
	ambiguous bool
}

type storedMetadata struct {
	daramjwee.Metadata
	StoredKey *string `json:"__stored_key,omitempty"`
}

func (m storedMetadata) MarshalJSON() ([]byte, error) {
	type payload struct {
		CacheTag   string    `json:"CacheTag,omitempty"`
		IsNegative bool      `json:"IsNegative"`
		CachedAt   time.Time `json:"CachedAt"`
		StoredKey  *string   `json:"__stored_key,omitempty"`
	}
	return json.Marshal(payload{
		CacheTag:   m.CacheTag,
		IsNegative: m.IsNegative,
		CachedAt:   m.CachedAt,
		StoredKey:  m.StoredKey,
	})
}

func (m *storedMetadata) UnmarshalJSON(data []byte) error {
	type payload struct {
		CacheTag   string    `json:"CacheTag,omitempty"`
		LegacyETag string    `json:"ETag,omitempty"`
		IsNegative bool      `json:"IsNegative"`
		CachedAt   time.Time `json:"CachedAt"`
		StoredKey  *string   `json:"__stored_key,omitempty"`
	}
	var p payload
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	m.Metadata = daramjwee.Metadata{
		CacheTag:   p.CacheTag,
		IsNegative: p.IsNegative,
		CachedAt:   p.CachedAt,
	}
	if m.CacheTag == "" {
		m.CacheTag = p.LegacyETag
	}
	m.StoredKey = p.StoredKey
	return nil
}

// Option configures the FileStore.
type Option func(*FileStore)

// WithCopyWrite sets the store to use a copy-and-truncate strategy
// instead of an atomic rename. This can be necessary for compatibility with
// some network filesystems like NFS, but it is non-atomic and may leave
// partial or orphaned files behind if a write fails.
func WithCopyWrite() Option {
	return func(fs *FileStore) {
		fs.useCopyWrite = true
	}
}

// WithCapacity sets the maximum capacity of the store in bytes.
// When capacity is exceeded, the eviction policy will be used to remove files.
// Concurrent replacements and eviction failures can leave the store over capacity until a later write.
// If capacity is 0 or less, the store has no limit.
func WithCapacity(capacity int64) Option {
	return func(fs *FileStore) {
		fs.capacity = capacity
	}
}

// WithEviction sets the eviction policy for the store.
// If policy is nil, a no-op policy is used (no eviction).
func WithEviction(policy daramjwee.EvictionPolicy) Option {
	return func(fs *FileStore) {
		fs.policy = policy
	}
}

// New creates a new FileStore.
// It ensures the base directory exists and initializes the file locking mechanism.
func New(dir string, logger log.Logger, opts ...Option) (*FileStore, error) {
	if logger == nil {
		logger = log.NewNopLogger()
	}
	dir = filepath.Clean(dir)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create base directory %s: %w", dir, err)
	}
	fs := &FileStore{
		baseDir:             dir,
		logger:              logger,
		lockManager:         NewFileLockManager(2048),
		generations:         make(map[string]uint64),
		activeWriters:       make(map[string]int),
		fileSizes:           make(map[string]int64),
		residentGenerations: make(map[string]uint64),
	}
	if now := time.Now().UnixNano(); now != 0 {
		fs.generationSeq.Store(uint64(now))
	}

	// Apply options
	for _, opt := range opts {
		opt(fs)
	}

	// Set default policy if none provided
	if fs.policy == nil {
		fs.policy = daramjwee.NewNullEvictionPolicy()
	}

	// Initialize current size by scanning existing files
	if err := fs.initializeCurrentSize(); err != nil {
		return nil, fmt.Errorf("filestore: initialize current size: %w", err)
	}

	return fs, nil
}

// ValidateTier rejects tier positions that would weaken the stream-through
// publish contract expected from the ordered tier chain.
func (fs *FileStore) ValidateTier(index int) error {
	if index == 0 && fs.useCopyWrite {
		return errors.New("filestore: WithCopyWrite mode does not support stream-through publish semantics and cannot be used as tier 0")
	}
	return nil
}

// GetStream reads an object from the store.
// It returns an io.ReadCloser, the object's metadata, and an error if any.
func (fs *FileStore) GetStream(ctx context.Context, key string) (io.ReadCloser, *daramjwee.Metadata, error) {
	for _, candidate := range fs.dataPathCandidates(key) {
		fs.lockManager.RLock(candidate.path)

		file, err := os.Open(candidate.path)
		if err != nil {
			fs.lockManager.RUnlock(candidate.path)
			if os.IsNotExist(err) {
				continue
			}
			return nil, nil, err
		}

		meta, storedKey, storedKeyPresent, dataOffset, err := readStoredMetadata(file)
		if err != nil {
			file.Close()
			fs.lockManager.RUnlock(candidate.path)
			return nil, nil, err
		}
		if !fs.candidateMatchesKey(candidate, key, storedKey, storedKeyPresent) {
			file.Close()
			fs.lockManager.RUnlock(candidate.path)
			continue
		}

		if _, err := file.Seek(dataOffset, io.SeekStart); err != nil {
			file.Close()
			fs.lockManager.RUnlock(candidate.path)
			return nil, nil, fmt.Errorf("failed to seek to data section: %w", err)
		}

		// Notify the policy that this key was accessed
		fs.mu.Lock()
		fs.policy.Touch(key)
		fs.mu.Unlock()

		// In atomic-rename mode on Unix, an open file descriptor stays valid
		// across concurrent rename/unlink, so release the stripe lock immediately
		// instead of holding it for the entire reader lifetime.
		if !fs.useCopyWrite && runtime.GOOS != "windows" {
			fs.lockManager.RUnlock(candidate.path)
			return file, meta, nil
		}

		return newLockedReadCloser(file, func() { fs.lockManager.RUnlock(candidate.path) }), meta, nil
	}
	return nil, nil, daramjwee.ErrNotFound
}

// BeginSet returns a sink that streams data to the store.
// The data is written to a temporary file and then atomically moved to the final location
// upon closing the writer, or copied if WithCopyWrite option is used.
func (fs *FileStore) BeginSet(ctx context.Context, key string, metadata *daramjwee.Metadata) (daramjwee.WriteSink, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("filestore: begin set: %w", err)
	}
	return fs.beginStagedSet(key, metadata)
}

func (fs *FileStore) BeginStagedSet(ctx context.Context, key string, metadata *daramjwee.Metadata) (daramjwee.StagedWriteSink, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("filestore: begin staged set: %w", err)
	}
	return fs.beginStagedSet(key, metadata)
}

func (fs *FileStore) beginStagedSet(key string, metadata *daramjwee.Metadata) (*stagedFileWriteSink, error) {
	path := fs.toDataPath(key)
	fs.beginGenerationTracking(key)
	trackingActive := true
	defer func() {
		if trackingActive {
			fs.finishGenerationTracking(key)
		}
	}()
	generation := fs.nextGeneration()

	// Ensure the directory exists for the target path
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return nil, fmt.Errorf("failed to create directory for key %s: %w", key, err)
	}

	tmpFile, err := os.CreateTemp(fs.baseDir, "daramjwee-tmp-*.data")
	if err != nil {
		return nil, err
	}

	// Write metadata to the temporary file first.
	if err := writeStoredMetadata(tmpFile, key, metadata); err != nil {
		tmpFile.Close()
		os.Remove(tmpFile.Name())
		return nil, err
	}

	cleanupTemp := func() error {
		if err := os.Remove(tmpFile.Name()); err != nil && !os.IsNotExist(err) {
			_ = level.Warn(fs.logger).Log("msg", "failed to remove temporary file", "file", tmpFile.Name(), "err", err)
			return err
		}
		return nil
	}

	abortCleanup := func() error {
		defer fs.finishGenerationTracking(key)
		return cleanupTemp()
	}

	onCommit := func(ctx context.Context) (err error) {
		if ctx == nil {
			ctx = context.Background()
		}
		defer fs.finishGenerationTracking(key)
		defer func() {
			if cleanupErr := cleanupTemp(); cleanupErr != nil && err == nil {
				err = fmt.Errorf("filestore: cleanup: %w", cleanupErr)
			}
		}()

		if err = ctx.Err(); err != nil {
			return fmt.Errorf("filestore: commit: %w", err)
		}

		fileInfo, err := os.Stat(tmpFile.Name())
		if err != nil {
			return fmt.Errorf("filestore: stat staged file: %w", err)
		}

		locked := fs.lockPaths([]string{path})
		defer func() {
			fs.unlockPaths(locked)
		}()

		if err = ctx.Err(); err != nil {
			return fmt.Errorf("filestore: commit: %w", err)
		}

		if current := fs.generationFloor(key); current > generation {
			return fmt.Errorf("filestore: commit superseded: %w", ErrGenerationSuperseded)
		}

		if fs.useCopyWrite {
			// Non-atomic copy strategy for NFS compatibility.
			if err := copyFile(tmpFile.Name(), path); err != nil {
				return fmt.Errorf("failed to copy temp file to final path: %w", err)
			}
		} else {
			// Atomic rename strategy.
			if err := os.Rename(tmpFile.Name(), path); err != nil {
				return fmt.Errorf("failed to rename temporary file: %w", err)
			}
		}

		// Update policy and size tracking after successful write
		victims := fs.updateAfterSet(key, fileInfo.Size(), generation)
		fs.setGenerationFloor(key, generation)

		// Release the publish stripe before acquiring any victim or legacy stripes.
		fs.unlockPaths(locked)
		locked = nil
		for _, victim := range victims {
			if err := fs.evictKey(victim); err != nil {
				_ = level.Warn(fs.logger).Log("msg", "failed to evict file", "key", victim.key, "err", err)
				fs.mu.Lock()
				if size, exists := fs.fileSizes[victim.key]; exists {
					fs.policy.Add(victim.key, size)
				}
				fs.mu.Unlock()
			}
		}
		if err := fs.removeLegacyPathOnly(key); err != nil {
			_ = level.Warn(fs.logger).Log("msg", "failed to remove legacy path after set", "key", key, "err", err)
		}

		return nil
	}

	// Hand off tracking responsibility to the writer's terminal callbacks.
	trackingActive = false
	return newStagedFileWriteSink(tmpFile, onCommit, abortCleanup), nil
}

// Delete removes an object from the store.
func (fs *FileStore) Delete(ctx context.Context, key string) error {
	candidates := fs.dataPathCandidates(key)
	paths := candidatePaths(candidates)
	locked := fs.lockPaths(paths)
	defer fs.unlockPaths(locked)
	generation := fs.nextGeneration()

	removablePaths, err := fs.deletablePaths(candidates, key)
	if err != nil {
		return err
	}
	if err := removeFiles(removablePaths); err != nil {
		return err
	}

	fs.mu.Lock()
	if fileSize, exists := fs.fileSizes[key]; exists {
		fs.currentSize -= fileSize
		delete(fs.fileSizes, key)
		delete(fs.residentGenerations, key)
	}
	fs.policy.Remove(key)
	fs.mu.Unlock()
	fs.setGenerationFloor(key, generation)
	fs.pruneGenerationIfIdle(key)

	return nil
}

// Stat reads the metadata of an object without reading the data.
func (fs *FileStore) Stat(ctx context.Context, key string) (*daramjwee.Metadata, error) {
	for _, candidate := range fs.dataPathCandidates(key) {
		fs.lockManager.RLock(candidate.path)

		file, err := os.Open(candidate.path)
		if err != nil {
			fs.lockManager.RUnlock(candidate.path)
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}

		meta, storedKey, storedKeyPresent, _, err := readStoredMetadata(file)
		closeErr := file.Close()
		fs.lockManager.RUnlock(candidate.path)
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if !fs.candidateMatchesKey(candidate, key, storedKey, storedKeyPresent) {
			continue
		}

		// Access via Stat should also be considered a "touch"
		fs.mu.Lock()
		fs.policy.Touch(key)
		fs.mu.Unlock()

		return meta, nil
	}
	return nil, daramjwee.ErrNotFound
}

// toDataPath converts a key into a safe file path within the base directory.
// It prevents path traversal by cleaning the path and ensuring it stays within baseDir.
func (fs *FileStore) toDataPath(key string) string {
	return filepath.Join(fs.baseDir, encodedKeyDir, encodeKey(key))
}

func (fs *FileStore) legacyDataPath(key string) string {
	safeFallback := func(key string) string {
		safeKey := strings.ReplaceAll(key, "..", "")
		safeKey = strings.ReplaceAll(safeKey, string(os.PathSeparator), "_")
		safeKey = strings.ReplaceAll(safeKey, "/", "_")
		if safeKey == "" {
			safeKey = "safe_fallback"
		}
		return filepath.Join(fs.baseDir, safeKey)
	}

	if key == "" {
		return filepath.Join(fs.baseDir, "empty_key")
	}

	slashedKey := filepath.ToSlash(key)
	cleanKey := filepath.Clean("/" + slashedKey)
	cleanKey = strings.TrimPrefix(cleanKey, "/")

	if cleanKey == "" || cleanKey == "." {
		cleanKey = "root_file"
	}

	fullPath := filepath.Join(fs.baseDir, cleanKey)

	absBase, err := filepath.Abs(fs.baseDir)
	if err != nil {
		return safeFallback(key)
	}

	absPath, err := filepath.Abs(fullPath)
	if err != nil {
		return safeFallback(key)
	}

	if !strings.HasPrefix(absPath+string(os.PathSeparator), absBase+string(os.PathSeparator)) && absPath != absBase {
		return safeFallback(key)
	}

	return fullPath
}

func (fs *FileStore) dataPathCandidates(key string) []dataPathCandidate {
	encodedPath := fs.toDataPath(key)
	legacyPath := fs.legacyDataPath(key)
	if legacyPath == encodedPath || hasOversizedPathComponent(legacyPath, fs.baseDir) {
		return []dataPathCandidate{{path: encodedPath, ambiguous: fs.isAmbiguousLegacyPath(encodedPath)}}
	}
	return []dataPathCandidate{
		{path: encodedPath, ambiguous: fs.isAmbiguousLegacyPath(encodedPath)},
		{path: legacyPath, isLegacy: true, ambiguous: fs.isAmbiguousLegacyPath(legacyPath)},
	}
}

func hasOversizedPathComponent(fullPath, baseDir string) bool {
	rel, err := filepath.Rel(baseDir, fullPath)
	if err != nil {
		return false
	}
	for _, part := range strings.Split(filepath.ToSlash(rel), "/") {
		if len(part) > 255 {
			return true
		}
	}
	return false
}

func (fs *FileStore) isAmbiguousLegacyPath(path string) bool {
	return filepath.Dir(path) == fs.baseDir && strings.HasPrefix(filepath.Base(path), encodedKeyPrefix)
}

func candidatePaths(candidates []dataPathCandidate) []string {
	paths := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		paths = append(paths, candidate.path)
	}
	return paths
}

func (fs *FileStore) candidateMatchesKey(candidate dataPathCandidate, key, storedKey string, storedKeyPresent bool) bool {
	if !candidate.ambiguous {
		return true
	}
	if !storedKeyPresent {
		return candidate.isLegacy
	}
	return storedKey == key
}

func (fs *FileStore) deletablePaths(candidates []dataPathCandidate, key string) ([]string, error) {
	removable := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		if !candidate.ambiguous {
			removable = append(removable, candidate.path)
			continue
		}

		storedKey, storedKeyPresent, err := fs.readStoredKeyForCandidate(candidate.path)
		if err != nil {
			return nil, err
		}
		if fs.candidateMatchesKey(candidate, key, storedKey, storedKeyPresent) {
			removable = append(removable, candidate.path)
		}
	}
	return removable, nil
}

func (fs *FileStore) readStoredKeyForCandidate(path string) (string, bool, error) {
	file, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", false, nil
		}
		return "", false, err
	}
	defer file.Close()

	_, storedKey, storedKeyPresent, _, err := readStoredMetadata(file)
	if err != nil {
		return "", false, err
	}
	return storedKey, storedKeyPresent, nil
}

// lockPaths acquires stripes in global order; callers must hold no path locks.
func (fs *FileStore) lockPaths(paths []string) []string {
	type slotPath struct {
		slot uint64
		path string
	}

	bySlot := make(map[uint64]string, len(paths))
	for _, path := range paths {
		slot := fs.lockManager.getSlot(path)
		if existing, ok := bySlot[slot]; !ok || path < existing {
			bySlot[slot] = path
		}
	}

	ordered := make([]slotPath, 0, len(bySlot))
	for slot, path := range bySlot {
		ordered = append(ordered, slotPath{slot: slot, path: path})
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].slot == ordered[j].slot {
			return ordered[i].path < ordered[j].path
		}
		return ordered[i].slot < ordered[j].slot
	})

	locked := make([]string, 0, len(ordered))
	for _, candidate := range ordered {
		fs.lockManager.Lock(candidate.path)
		locked = append(locked, candidate.path)
	}
	return locked
}

func (fs *FileStore) unlockPaths(paths []string) {
	for i := len(paths) - 1; i >= 0; i-- {
		fs.lockManager.Unlock(paths[i])
	}
}

func removeFiles(paths []string) error {
	for _, path := range paths {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func writeStoredMetadata(w io.Writer, key string, meta *daramjwee.Metadata) error {
	storedKey := key
	return writeStoredMetadataEnvelope(w, storedMetadata{
		Metadata:  derefMetadata(meta),
		StoredKey: &storedKey,
	})
}

func writeStoredMetadataEnvelope(w io.Writer, meta storedMetadata) error {
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("failed to marshal metadata: %w", err)
	}

	var lenBuf [4]byte                                            // stack-allocated
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(metaBytes))) //nolint:gosec // G115: metadata length is bounded by practical limits

	if _, err := w.Write(lenBuf[:]); err != nil {
		return fmt.Errorf("failed to write metadata length: %w", err)
	}
	if _, err := w.Write(metaBytes); err != nil {
		return fmt.Errorf("failed to write metadata: %w", err)
	}
	return nil
}

func derefMetadata(meta *daramjwee.Metadata) daramjwee.Metadata {
	if meta == nil {
		return daramjwee.Metadata{}
	}
	return *meta
}

func readStoredMetadata(r io.Reader) (*daramjwee.Metadata, string, bool, int64, error) {
	var lenBuf [4]byte // stack-allocated
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, "", false, 0, daramjwee.ErrNotFound // Treat empty/short files as not found
		}
		return nil, "", false, 0, fmt.Errorf("failed to read metadata length: %w", err)
	}

	metaLen := binary.BigEndian.Uint32(lenBuf[:])
	// Add a sanity check for metaLen to avoid allocating huge buffers
	if metaLen > 10*1024*1024 { // 10MB limit for metadata
		return nil, "", false, 0, fmt.Errorf("metadata size is too large: %d bytes", metaLen)
	}

	metaBytes := make([]byte, metaLen)
	if _, err := io.ReadFull(r, metaBytes); err != nil {
		return nil, "", false, 0, fmt.Errorf("failed to read metadata bytes: %w", err)
	}

	var meta storedMetadata
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return nil, "", false, 0, fmt.Errorf("failed to unmarshal metadata: %w", err)
	}

	dataOffset := int64(4 + metaLen)
	if meta.StoredKey == nil {
		return &meta.Metadata, "", false, dataOffset, nil
	}
	return &meta.Metadata, *meta.StoredKey, true, dataOffset, nil
}

// copyFilePool is a pool of reusable buffers for file copy operations.
var copyFilePool = sync.Pool{
	New: func() any {
		buf := make([]byte, 32*1024) // 32KB buffer
		return &buf
	},
}

// copyFile copies a file from src to dst using a pooled buffer to minimize allocations.
func copyFile(src, dst string) (err error) {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := in.Close(); err == nil {
			err = closeErr
		}
	}()

	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := out.Close(); err == nil {
			err = closeErr
		}
	}()

	bufPtr, _ := copyFilePool.Get().(*[]byte)
	defer copyFilePool.Put(bufPtr)
	buf := *bufPtr

	_, err = io.CopyBuffer(out, in, buf)
	return err
}

// lockedReadCloser wraps an os.File and executes an unlock function on Close.
// The unlock function runs exactly once, so the read pin is released even if
// Close is called multiple times.
type lockedReadCloser struct {
	*os.File
	unlockOnce sync.Once
	unlockFunc func()
}

// newLockedReadCloser creates a new lockedReadCloser.
func newLockedReadCloser(f *os.File, unlockFunc func()) io.ReadCloser {
	return &lockedReadCloser{File: f, unlockFunc: unlockFunc}
}

// Close closes the underlying file and executes the unlock function.
func (lrc *lockedReadCloser) Close() error {
	err := lrc.File.Close()
	lrc.unlockOnce.Do(lrc.unlockFunc)
	return err
}

type stagedFileWriteSink struct {
	file     *os.File
	onCommit func(context.Context) error
	onAbort  func() error
	mu       sync.Mutex
	done     bool
}

func newStagedFileWriteSink(f *os.File, onCommit func(context.Context) error, onAbort func() error) *stagedFileWriteSink {
	return &stagedFileWriteSink{file: f, onCommit: onCommit, onAbort: onAbort}
}

func (s *stagedFileWriteSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done || s.file == nil {
		return 0, io.ErrClosedPipe
	}
	return s.file.Write(p)
}

func (s *stagedFileWriteSink) Close() error {
	return s.Commit(context.Background())
}

func (s *stagedFileWriteSink) Commit(ctx context.Context) error {
	file, ok := s.markDone()
	if !ok {
		return nil
	}

	closeErr := file.Close()
	if closeErr != nil {
		abortErr := s.abort()
		return errors.Join(closeErr, abortErr)
	}

	commitErr := s.onCommit(ctx)
	if commitErr != nil {
		return commitErr
	}
	return closeErr
}

func (s *stagedFileWriteSink) Abort() error {
	file, ok := s.markDone()
	if !ok {
		return nil
	}

	closeErr := file.Close()
	abortErr := s.abort()
	return errors.Join(closeErr, abortErr)
}

func (s *stagedFileWriteSink) markDone() (*os.File, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done || s.file == nil {
		return nil, false
	}
	s.done = true
	file := s.file
	s.file = nil
	return file, true
}

func (s *stagedFileWriteSink) abort() error {
	if s.onAbort == nil {
		return nil
	}
	return s.onAbort()
}

// initializeCurrentSize scans the base directory to calculate the current total size
// and populate the fileSizes map for existing files.
// It uses os.ReadDir for efficiency and processes files in a single pass.
func (fs *FileStore) initializeCurrentSize() error {
	type policyOperation struct {
		key    string
		size   int64
		remove bool
	}

	fileSizes := make(map[string]int64)
	var currentSize int64
	var policyOperations []policyOperation

	// Process legacy paths (both root-level and nested subdirectories, excluding encodedKeyDir)
	walkErr := filepath.WalkDir(fs.baseDir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == fs.baseDir {
			return nil
		}
		name := entry.Name()
		if entry.IsDir() {
			if path == filepath.Join(fs.baseDir, encodedKeyDir) {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(name, "daramjwee-tmp-") {
			return nil
		}

		rel, relErr := filepath.Rel(fs.baseDir, path)
		if relErr != nil {
			return nil //nolint:nilerr // skip unreadable relative path during startup scan
		}
		relSlash := filepath.ToSlash(rel)

		info, infoErr := entry.Info()
		if infoErr != nil {
			return nil //nolint:nilerr // skip vanished/unreadable file during startup scan
		}

		key, keyErr := fs.storedKeyForPath(path, relSlash)
		if keyErr != nil {
			// If we can't read metadata for an ambiguous legacy path, propagate the error
			if fs.isAmbiguousLegacyPath(path) {
				return keyErr
			}
			return nil
		}

		size := info.Size()

		if oldSize, exists := fileSizes[key]; exists {
			currentSize -= oldSize
			policyOperations = append(policyOperations, policyOperation{key: key, remove: true})
		}
		fileSizes[key] = size
		currentSize += size
		policyOperations = append(policyOperations, policyOperation{key: key, size: size})
		return nil
	})
	if walkErr != nil {
		return walkErr
	}

	// Process encoded key directory
	encodedDir := filepath.Join(fs.baseDir, encodedKeyDir)
	encodedEntries, err := os.ReadDir(encodedDir)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if err == nil {
		for _, entry := range encodedEntries {
			if entry.IsDir() {
				continue
			}

			name := entry.Name()

			// Skip temporary files
			if strings.HasPrefix(name, "daramjwee-tmp-") {
				continue
			}

			// Get file info for size
			info, infoErr := entry.Info()
			if infoErr != nil {
				continue
			}

			path := filepath.Join(encodedDir, name)
			key, keyErr := fs.storedKeyForPath(path, filepath.ToSlash(filepath.Join(encodedKeyDir, name)))
			if keyErr != nil {
				continue
			}

			size := info.Size()

			if oldSize, exists := fileSizes[key]; exists {
				currentSize -= oldSize
				policyOperations = append(policyOperations, policyOperation{key: key, remove: true})
			}
			fileSizes[key] = size
			currentSize += size
			policyOperations = append(policyOperations, policyOperation{key: key, size: size})
		}
	}

	fs.fileSizes = fileSizes
	fs.currentSize = currentSize
	for _, operation := range policyOperations {
		if operation.remove {
			fs.policy.Remove(operation.key)
			continue
		}
		fs.policy.Add(operation.key, operation.size)
	}
	return nil
}

func (fs *FileStore) nextGeneration() uint64 {
	return fs.generationSeq.Add(1)
}

func (fs *FileStore) generationFloor(key string) uint64 {
	fs.generationMu.Lock()
	defer fs.generationMu.Unlock()
	return fs.generations[key]
}

func (fs *FileStore) setGenerationFloor(key string, generation uint64) {
	fs.generationMu.Lock()
	defer fs.generationMu.Unlock()
	if generation > fs.generations[key] {
		fs.generations[key] = generation
	}
}

func (fs *FileStore) beginGenerationTracking(key string) {
	fs.generationMu.Lock()
	defer fs.generationMu.Unlock()
	fs.activeWriters[key]++
}

func (fs *FileStore) finishGenerationTracking(key string) {
	fs.generationMu.Lock()
	defer fs.generationMu.Unlock()

	active := fs.activeWriters[key]
	if active == 0 {
		return
	}
	if active == 1 {
		delete(fs.activeWriters, key)
		delete(fs.generations, key)
		return
	}
	fs.activeWriters[key] = active - 1
}

func (fs *FileStore) pruneGenerationIfIdle(key string) {
	fs.generationMu.Lock()
	defer fs.generationMu.Unlock()
	if fs.activeWriters[key] == 0 {
		delete(fs.activeWriters, key)
		delete(fs.generations, key)
	}
}

func (fs *FileStore) storedKeyForPath(path, relPath string) (string, error) {
	if fs.isAmbiguousLegacyPath(path) || strings.HasPrefix(filepath.Base(relPath), hashedKeyPrefix) {
		storedKey, storedKeyPresent, err := fs.readStoredKeyForCandidate(path)
		if err != nil {
			return "", err
		}
		if storedKeyPresent {
			return storedKey, nil
		}
		return relPath, nil
	}

	if key, ok := decodeStoredKey(relPath); ok {
		return key, nil
	}
	return relPath, nil
}

type evictionVictim struct {
	key        string
	generation uint64
}

// updateAfterSet runs under the publish stripe; victims must be evicted after unlocking it.
func (fs *FileStore) updateAfterSet(key string, newFileSize int64, generation uint64) []evictionVictim {
	fs.mu.Lock()

	// If the file already existed, subtract its old size
	if oldSize, exists := fs.fileSizes[key]; exists {
		fs.currentSize -= oldSize
	}

	// Add the new file size
	fs.fileSizes[key] = newFileSize
	fs.residentGenerations[key] = generation
	fs.currentSize += newFileSize
	fs.policy.Add(key, newFileSize)

	// Collect keys to evict while holding the lock
	var victims []evictionVictim
	projectedSize := fs.currentSize
	scheduled := make(map[string]struct{})
	if fs.capacity > 0 {
		skippedSelf := false
		for projectedSize > fs.capacity {
			candidates := fs.policy.Evict()
			if len(candidates) == 0 {
				break
			}
			// Keep the entry that this commit just published.
			previouslySkipped := skippedSelf
			var filteredCandidates []string
			sawSelf := false
			for _, candidate := range candidates {
				if candidate == key {
					sawSelf = true
					skippedSelf = true
					continue
				}
				if _, alreadyScheduled := scheduled[candidate]; alreadyScheduled {
					continue
				}
				filteredCandidates = append(filteredCandidates, candidate)
			}

			if len(filteredCandidates) == 0 {
				if sawSelf && !previouslySkipped && len(fs.fileSizes)-len(scheduled) > 1 {
					continue
				}
				// If only the current key was a candidate, we can't evict it now.
				// This means the cache might temporarily exceed capacity.
				_ = level.Warn(fs.logger).Log("msg", "eviction failed, policy only suggested evicting the key being written", "key", key)
				break
			}

			for _, keyToEvict := range filteredCandidates {
				scheduled[keyToEvict] = struct{}{}
				if size, exists := fs.fileSizes[keyToEvict]; exists {
					victims = append(victims, evictionVictim{key: keyToEvict, generation: fs.residentGenerations[keyToEvict]})
					projectedSize -= size
				}
			}
		}
		if skippedSelf {
			// Policy.Evict() removes returned candidates internally; re-add the
			// kept key so it is never permanently orphaned from eviction tracking.
			fs.policy.Add(key, newFileSize)
		}
	}

	fs.mu.Unlock()

	return victims
}

func (fs *FileStore) evictKey(victim evictionVictim) error {
	key := victim.key
	candidates := fs.dataPathCandidates(key)
	paths := candidatePaths(candidates)
	locked := fs.lockPaths(paths)
	defer fs.unlockPaths(locked)

	fs.mu.RLock()
	_, resident := fs.fileSizes[key]
	currentGeneration := fs.residentGenerations[key]
	fs.mu.RUnlock()
	if !resident || currentGeneration != victim.generation {
		return nil
	}

	removablePaths, err := fs.deletablePaths(candidates, key)
	if err != nil {
		return err
	}
	if err := removeFiles(removablePaths); err != nil {
		return fmt.Errorf("failed to remove file during eviction: %w", err)
	}

	fs.mu.Lock()
	if size, exists := fs.fileSizes[key]; exists {
		fs.currentSize -= size
		delete(fs.fileSizes, key)
		delete(fs.residentGenerations, key)
	}
	fs.policy.Remove(key)
	fs.mu.Unlock()
	_ = level.Debug(fs.logger).Log("msg", "file evicted", "key", key)

	return nil
}

func (fs *FileStore) removeLegacyPathOnly(key string) error {
	legacyPath := fs.legacyDataPath(key)
	currentPath := fs.toDataPath(key)
	if legacyPath == currentPath || hasOversizedPathComponent(legacyPath, fs.baseDir) {
		return nil
	}

	candidate := dataPathCandidate{
		path:      legacyPath,
		isLegacy:  true,
		ambiguous: fs.isAmbiguousLegacyPath(legacyPath),
	}

	locked := fs.lockPaths([]string{candidate.path})
	defer fs.unlockPaths(locked)

	if candidate.ambiguous {
		storedKey, storedKeyPresent, err := fs.readStoredKeyForCandidate(candidate.path)
		if err != nil {
			return err
		}
		if !fs.candidateMatchesKey(candidate, key, storedKey, storedKeyPresent) {
			return nil
		}
	}

	err := os.Remove(candidate.path)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to remove legacy file: %w", err)
	}
	return nil
}

func encodeKey(key string) string {
	encoded := encodedKeyPrefix + base64.RawURLEncoding.EncodeToString([]byte(key))
	if len(encoded) <= maxEncodedKeyFilename {
		return encoded
	}
	sum := sha256.Sum256([]byte(key))
	return hashedKeyPrefix + hex.EncodeToString(sum[:])
}

func decodeStoredKey(relPath string) (string, bool) {
	if dir := filepath.Dir(relPath); dir != "." && dir != encodedKeyDir {
		return "", false
	}
	name := filepath.Base(relPath)
	if !strings.HasPrefix(name, encodedKeyPrefix) {
		return "", false
	}
	decoded, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(name, encodedKeyPrefix))
	if err != nil {
		return "", false
	}
	return string(decoded), true
}
