//go:build objectstore_s3 || objectstore_all

package provider

import (
	"context"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
	"github.com/mrchypark/daramjwee/pkg/store/objectstore/s3"
)

func init() {
	Register("s3", func(ctx context.Context, cfg Config) (objectstore.Backend, error) {
		return s3.New(ctx, s3.Config{
			Bucket:              cfg.Bucket,
			Region:              cfg.Region,
			Endpoint:            cfg.Endpoint,
			AccessKey:           cfg.AccessKey,
			SecretKey:           cfg.SecretKey,
			SessionToken:        cfg.SessionToken,
			UsePathStyle:        cfg.UsePathStyle,
			DisableChecksum:     cfg.DisableChecksum,
			UnsignedPayload:     cfg.UnsignedPayload,
			SingleShotThreshold: cfg.SingleShotThreshold,
			PartSize:            cfg.PartSize,
			UploadConcurrency:   cfg.UploadConcurrency,
		})
	})
}
