//go:build objectstore_oss || objectstore_all

package provider

import (
	"context"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
	"github.com/mrchypark/daramjwee/pkg/store/objectstore/oss"
)

func init() {
	Register("oss", func(ctx context.Context, cfg Config) (objectstore.Backend, error) {
		return oss.New(ctx, oss.Config{
			Bucket:              cfg.Bucket,
			Region:              cfg.Region,
			Endpoint:            cfg.Endpoint,
			AccessKeyID:         cfg.AccessKey,
			AccessKeySecret:     cfg.SecretKey,
			SecurityToken:       cfg.SessionToken,
			UsePathStyle:        cfg.UsePathStyle,
			DisableCRC64:        cfg.DisableChecksum,
			SingleShotThreshold: cfg.SingleShotThreshold,
			PartSize:            cfg.PartSize,
			UploadConcurrency:   cfg.UploadConcurrency,
		})
	})
}
