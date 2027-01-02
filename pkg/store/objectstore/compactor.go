package objectstore

import (
	"context"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"encoding/json"
)

func (s *Store) Compact(ctx context.Context, olderThan time.Duration) (SweepStats, error) {
	var stats SweepStats
	if err := s.ensureReady(); err != nil {
		return stats, err
	}
	if err := s.remoteState.acquire(ctx); err != nil {
		return stats, err
	}
	defer s.remoteState.release()

	reachable, err := s.collectReachableRemotePaths(ctx, &stats)
	if err != nil {
		return stats, err
	}

	cutoff := s.now().Add(-olderThan)
	immediate := olderThan <= 0
	candidates, err := s.collectRemoteCandidates(ctx, ensureDir(joinPath(s.prefix, "segments")), cutoff)
	if err != nil {
		return stats, err
	}
	blobCandidates, err := s.collectRemoteCandidates(ctx, s.blobRoot(), cutoff)
	if err != nil {
		return stats, err
	}
	candidates = append(candidates, blobCandidates...)

	// Re-read references after fixing the candidate set. An uploader either
	// appears in this snapshot or uploaded too late to be a candidate.
	// collectReachableRemotePaths already includes upload intents.
	latestSnapshot, err := s.collectReachableRemotePaths(ctx, &SweepStats{})
	if err != nil {
		return stats, err
	}
	for name := range latestSnapshot {
		reachable[name] = struct{}{}
	}
	receipts, err := s.collectGCReceipts(ctx)
	if err != nil {
		return stats, err
	}
	s.reclaimRemoteObjects(ctx, candidates, reachable, receipts, &stats)
	if err := s.pruneStaleCheckpoints(ctx, cutoff, immediate, &stats); err != nil {
		return stats, err
	}

	s.logger.Debug("objectstore compaction complete", "scanned", stats.Scanned, "reachable", stats.Reachable, "deleted", stats.Deleted, "failed", stats.Failed)
	return stats, nil
}

func (s *Store) CompactStale(ctx context.Context) (SweepStats, error) {
	return s.Compact(ctx, s.gcGrace)
}

func (s *Store) collectReachableRemotePaths(ctx context.Context, stats *SweepStats) (map[string]struct{}, error) {
	reachable := make(map[string]struct{})
	remoteEntryKeys := make(map[string]struct{})
	legacyManifests := make(map[string]string)
	localRemotePaths := make(map[string]string)

	if s.catalog != nil {
		for key, entry := range s.catalog.Entries() {
			if entry.Missing || entry.RemotePath == "" {
				continue
			}
			localRemotePaths[key] = entry.RemotePath
		}
	}

	err := s.bucket.Iter(ctx, ensureDir(joinPath(s.prefix, "manifests")), func(name string) error {
		if strings.HasSuffix(name, "/") {
			return nil
		}
		stats.Scanned++
		reader, err := s.bucket.Get(ctx, name) //nolint:govet // shadow: iterator callback error handling
		if err != nil {
			if s.bucket.IsNotFound(err) {
				return nil
			}
			return err
		}
		defer reader.Close()

		data, err := io.ReadAll(reader)
		if err != nil {
			return err
		}
		var m manifest
		if unmarshalErr := json.Unmarshal(data, &m); unmarshalErr != nil {
			return unmarshalErr
		}
		if m.BlobPath == "" {
			return fmt.Errorf("objectstore: compact: manifest %q is missing blob_path", name)
		}
		base := path.Base(name)
		if !strings.HasSuffix(base, ".json") {
			return fmt.Errorf("objectstore: manifest %q has an invalid name", name)
		}
		key, err := decodeKey(strings.TrimSuffix(base, ".json"))
		if err != nil {
			return fmt.Errorf("objectstore: decode manifest key %q: %w", name, err)
		}
		legacyManifests[key] = m.BlobPath
		return nil
	})
	if err != nil {
		return nil, err
	}

	err = s.bucket.Iter(ctx, ensureDir(joinPath(s.prefix, "entries")), func(name string) error {
		if strings.HasSuffix(name, "/") {
			return nil
		}
		stats.Scanned++
		reader, getErr := s.bucket.Get(ctx, name)
		if getErr != nil {
			if s.bucket.IsNotFound(getErr) {
				return nil
			}
			return getErr
		}
		defer reader.Close()
		var entry checkpointEntry
		if _, decErr := decodeCheckpointEntry(reader, &entry); decErr != nil {
			return decErr
		}
		base := path.Base(name)
		if !strings.HasSuffix(base, ".json") {
			return fmt.Errorf("objectstore: remote entry %q has an invalid name", name)
		}
		key, keyErr := decodeKey(strings.TrimSuffix(base, ".json"))
		if keyErr != nil {
			return fmt.Errorf("objectstore: decode remote entry key %q: %w", name, keyErr)
		}
		remoteEntryKeys[key] = struct{}{}
		if entry.Missing {
			return nil
		}
		if entry.SegmentPath == "" {
			return fmt.Errorf("objectstore: compact: remote entry %q is missing segment_path", name)
		}
		reachable[entry.SegmentPath] = struct{}{}
		stats.Reachable++
		return nil
	})
	if err != nil {
		return nil, err
	}
	for key, remotePath := range localRemotePaths {
		if _, authoritative := remoteEntryKeys[key]; authoritative {
			continue
		}
		reachable[remotePath] = struct{}{}
	}
	for key, blobPath := range legacyManifests {
		if _, authoritative := remoteEntryKeys[key]; authoritative {
			continue
		}
		reachable[blobPath] = struct{}{}
		stats.Reachable++
	}

	if intentErr := s.collectUploadIntentPaths(ctx, reachable, stats); intentErr != nil {
		return nil, intentErr
	}

	err = s.bucket.Iter(ctx, ensureDir(joinPath(s.prefix, "checkpoints")), func(name string) error {
		if path.Base(name) != "latest.json" {
			return nil
		}
		stats.Scanned++
		reader, getErr := s.bucket.Get(ctx, name)
		if getErr != nil {
			if s.bucket.IsNotFound(getErr) {
				return nil
			}
			return getErr
		}
		defer reader.Close()

		var cp checkpoint
		if decErr := decodeCheckpoint(reader, &cp); decErr != nil {
			return decErr
		}
		if cp.Entries == nil {
			return fmt.Errorf("objectstore: compact: checkpoint %q is missing entries", name)
		}
		for key, entry := range cp.Entries {
			if _, authoritative := remoteEntryKeys[key]; authoritative {
				continue
			}
			if entry.SegmentPath == "" {
				return fmt.Errorf("objectstore: compact: checkpoint %q entry %q is missing segment_path", name, key)
			}
			reachable[entry.SegmentPath] = struct{}{}
			stats.Reachable++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return reachable, nil
}

func (s *Store) collectUploadIntentPaths(ctx context.Context, reachable map[string]struct{}, stats *SweepStats) error {
	return s.bucket.Iter(ctx, ensureDir(joinPath(s.prefix, "uploads")), func(name string) error {
		if strings.HasSuffix(name, "/") {
			return nil
		}
		stats.Scanned++
		reader, err := s.bucket.Get(ctx, name)
		if err != nil {
			if s.bucket.IsNotFound(err) {
				return nil
			}
			return err
		}
		defer reader.Close()
		var intent uploadIntent
		if err := decodeUploadIntent(reader, &intent); err != nil {
			return fmt.Errorf("objectstore: decode upload intent %q: %w", name, err)
		}
		if !s.isPackedRemotePath(intent.RemotePath) && !strings.HasPrefix(intent.RemotePath, s.blobRoot()) {
			return fmt.Errorf("objectstore: upload intent %q has invalid remote_path", name)
		}
		if intent.Version == 2 && (intent.Completed || intent.Abandoned) {
			if err := s.bucket.Delete(ctx, name); ignoreNotFound(err, s.bucket) == nil {
				return nil
			} else {
				s.logger.Warn("failed to clear terminal upload intent", "path", name, "err", err)
			}
		}
		reachable[intent.RemotePath] = struct{}{}
		stats.Reachable++
		return nil
	})
}

func (s *Store) collectGCReceipts(ctx context.Context) (map[string]string, error) {
	receipts := make(map[string]string)
	err := s.bucket.Iter(ctx, ensureDir(joinPath(s.prefix, "gc-receipts")), func(name string) error {
		if strings.HasSuffix(name, "/") {
			return nil
		}
		reader, err := s.bucket.Get(ctx, name)
		if err != nil {
			if s.bucket.IsNotFound(err) {
				return nil
			}
			return err
		}
		defer reader.Close()
		var receipt uploadIntent
		if err := decodeUploadIntent(reader, &receipt); err != nil {
			return fmt.Errorf("objectstore: decode GC receipt %q: %w", name, err)
		}
		if receipt.Version != 2 || (!receipt.Completed && !receipt.Abandoned) || receipt.RemotePath == "" || (!s.isPackedRemotePath(receipt.RemotePath) && !strings.HasPrefix(receipt.RemotePath, s.blobRoot())) {
			return fmt.Errorf("objectstore: GC receipt %q has invalid remote_path", name)
		}
		receipts[receipt.RemotePath] = name
		return nil
	})
	return receipts, err
}

func decodeUploadIntent(reader io.Reader, intent *uploadIntent) error {
	data, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, intent)
}

func (s *Store) collectRemoteCandidates(ctx context.Context, root string, cutoff time.Time) ([]string, error) {
	if root == "" {
		return nil, nil
	}
	var candidates []string
	err := s.bucket.Iter(ctx, root, func(name string) error {
		if strings.HasSuffix(name, "/") {
			return nil
		}
		createdAt, ok := objectTimestampFromPath(name)
		if !ok || createdAt.After(cutoff) {
			return nil
		}
		candidates = append(candidates, name)
		return nil
	})
	return candidates, err
}

func (s *Store) reclaimRemoteObjects(ctx context.Context, candidates []string, reachable map[string]struct{}, receipts map[string]string, stats *SweepStats) {
	if batcher, ok := s.bucket.(BatchDeleter); ok {
		s.reclaimRemoteObjectsBatch(ctx, batcher, candidates, reachable, receipts, stats)
		return
	}
	for _, name := range candidates {
		if _, ok := reachable[name]; ok {
			continue
		}
		receipt, ok := receipts[name]
		if !ok {
			continue
		}
		if err := s.bucket.Delete(ctx, name); err != nil {
			if ignoreNotFound(err, s.bucket) != nil {
				stats.Failed++
				s.logger.Warn("failed to reclaim remote object", "path", name, "err", err)
			}
			continue
		}
		stats.Deleted++
		if err := s.bucket.Delete(ctx, receipt); ignoreNotFound(err, s.bucket) != nil {
			stats.Failed++
			s.logger.Warn("failed to clear GC receipt", "path", receipt, "err", err)
		}
	}
}

func (s *Store) reclaimRemoteObjectsBatch(ctx context.Context, batcher BatchDeleter, candidates []string, reachable map[string]struct{}, receipts map[string]string, stats *SweepStats) {
	var toDelete []string
	for _, name := range candidates {
		if _, ok := reachable[name]; ok {
			continue
		}
		if _, ok := receipts[name]; !ok {
			continue
		}
		toDelete = append(toDelete, name)
	}
	if len(toDelete) == 0 {
		return
	}

	failedPayloads, err := batcher.DeleteBatch(ctx, toDelete)
	if err != nil {
		stats.Failed += len(toDelete)
		s.logger.Warn("batch reclaim of remote objects failed", "count", len(toDelete), "err", err)
		return
	}

	var receiptsToDelete []string
	for _, name := range toDelete {
		if delErr, failed := failedPayloads[name]; failed {
			if ignoreNotFound(delErr, s.bucket) != nil {
				stats.Failed++
				s.logger.Warn("failed to reclaim remote object", "path", name, "err", delErr)
			}
			continue
		}
		stats.Deleted++
		receiptsToDelete = append(receiptsToDelete, receipts[name])
	}
	if len(receiptsToDelete) == 0 {
		return
	}

	failedReceipts, err := batcher.DeleteBatch(ctx, receiptsToDelete)
	if err != nil {
		stats.Failed += len(receiptsToDelete)
		s.logger.Warn("batch delete of GC receipts failed", "count", len(receiptsToDelete), "err", err)
		return
	}
	for receipt, delErr := range failedReceipts {
		if ignoreNotFound(delErr, s.bucket) != nil {
			stats.Failed++
			s.logger.Warn("failed to clear GC receipt", "path", receipt, "err", delErr)
		}
	}
}

func (s *Store) pruneStaleCheckpoints(ctx context.Context, cutoff time.Time, immediate bool, stats *SweepStats) error {
	root := ensureDir(joinPath(s.prefix, "checkpoints"))
	if root == "" {
		return nil
	}
	var stale []string
	if err := s.bucket.Iter(ctx, root, func(name string) error {
		if strings.HasSuffix(name, "/") || path.Base(name) == "latest.json" {
			return nil
		}
		if !immediate {
			createdAt, ok := objectTimestampFromPath(name)
			if !ok || createdAt.After(cutoff) {
				return nil
			}
		}
		stale = append(stale, name)
		return nil
	}); err != nil {
		return err
	}
	if len(stale) == 0 {
		return nil
	}
	if batcher, ok := s.bucket.(BatchDeleter); ok {
		failed, err := batcher.DeleteBatch(ctx, stale)
		if err != nil {
			stats.Failed += len(stale)
			s.logger.Warn("batch prune of stale checkpoints failed", "count", len(stale), "err", err)
			return nil
		}
		for _, name := range stale {
			if delErr, isFailed := failed[name]; isFailed {
				if ignoreNotFound(delErr, s.bucket) != nil {
					stats.Failed++
					s.logger.Warn("failed to prune stale checkpoint", "path", name, "err", delErr)
				}
				continue
			}
			stats.Deleted++
		}
		return nil
	}
	for _, name := range stale {
		if err := s.bucket.Delete(ctx, name); err != nil {
			if ignoreNotFound(err, s.bucket) != nil {
				stats.Failed++
				s.logger.Warn("failed to prune stale checkpoint", "path", name, "err", err)
			}
			continue
		}
		stats.Deleted++
	}
	return nil
}
