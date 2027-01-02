//go:build objectstore_gcs || objectstore_all

package provider

import (
	"context"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
	"github.com/mrchypark/daramjwee/pkg/store/objectstore/gcs"
)

func init() {
	Register("gcs", func(ctx context.Context, cfg Config) (objectstore.Backend, error) {
		return gcs.New(ctx, gcs.Config{
			Bucket:                 cfg.Bucket,
			UseGRPC:                cfg.UseGRPC,
			Endpoint:               cfg.Endpoint,
			WithoutAuthentication:  cfg.WithoutAuthentication,
			SingleShotThreshold:    cfg.SingleShotThreshold,
			ChunkSize:              int(cfg.PartSize),
			BatchDeleteConcurrency: cfg.BatchDeleteConcurrency,
		})
	})
}
