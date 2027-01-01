package shard

import (
	"crypto/sha256"
	"fmt"
	"path"
)

func ForKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return fmt.Sprintf("%02x", sum[0])
}

func SegmentObjectPath(prefix, shardID, segmentID string) string {
	return join(prefix, "segments", shardID, segmentID+".seg")
}

func CheckpointObjectPath(prefix, shardID string) string {
	return join(prefix, "checkpoints", shardID, "latest.json")
}

func join(parts ...string) string {
	filtered := make([]string, 0, len(parts))
	for _, part := range parts {
		if part != "" {
			filtered = append(filtered, part)
		}
	}
	if len(filtered) == 0 {
		return ""
	}
	return path.Join(filtered...)
}
