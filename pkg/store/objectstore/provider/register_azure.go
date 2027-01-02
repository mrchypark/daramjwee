//go:build objectstore_azure || objectstore_all

package provider

import (
	"context"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
	"github.com/mrchypark/daramjwee/pkg/store/objectstore/azure"
)

func init() {
	Register("azure", func(ctx context.Context, cfg Config) (objectstore.Backend, error) {
		return azure.New(ctx, azure.Config{
			Container:              cfg.Bucket,
			ConnectionString:       cfg.ConnectionString,
			ServiceURL:             cfg.Endpoint,
			AccountName:            cfg.AccountName,
			AccountKey:             cfg.AccountKey,
			CreateContainer:        cfg.CreateContainer,
			SingleShotThreshold:    cfg.SingleShotThreshold,
			BlockSize:              cfg.PartSize,
			UploadConcurrency:      cfg.UploadConcurrency,
			BatchDeleteConcurrency: cfg.BatchDeleteConcurrency,
		})
	})
}
