package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/mrchypark/daramjwee/examples/internal/objectstoredemo"
	"github.com/mrchypark/daramjwee/pkg/store/objectstore/s3"
)

type exampleConfig struct {
	bucket    string
	endpoint  string
	region    string
	accessKey string
	secretKey string
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	cfg, err := loadExampleConfig(os.Getenv)
	if err != nil {
		fatal(logger, "load example config", err)
	}

	if err := ensureBucketReady(ctx, cfg); err != nil {
		fatal(logger, "prepare RustFS bucket", err)
	}

	bucket, err := s3.New(ctx, buildBucketConfig(cfg))
	if err != nil {
		fatal(logger, "create S3 objectstore bucket", err)
	}
	defer bucket.Close()

	prefix := fmt.Sprintf("examples/%s/%d", objectstoredemo.SanitizePrefix("file-objstore-s3-vind"), time.Now().UnixNano())
	summary, err := objectstoredemo.RunOrderedTierScenario(ctx, logger, bucket, prefix, "rustfs")
	if err != nil {
		fatal(logger, "run ordered-tier scenario", err)
	}
	logger.Info("verification summary", "tier0_dir", summary.Tier0Dir, "tier1_workspace", summary.Tier1Workspace)
}

func loadExampleConfig(getenv func(string) string) (exampleConfig, error) {
	cfg := exampleConfig{
		bucket:    getenvDefault(getenv, "DARAMJWEE_S3_BUCKET", "daramjwee-s3-local"),
		endpoint:  getenvDefault(getenv, "DARAMJWEE_S3_ENDPOINT", "127.0.0.1:9000"),
		region:    getenvDefault(getenv, "DARAMJWEE_S3_REGION", "us-east-1"),
		accessKey: getenvDefault(getenv, "DARAMJWEE_S3_ACCESS_KEY", "rustfsadmin"),
		secretKey: getenvDefault(getenv, "DARAMJWEE_S3_SECRET_KEY", "ChangeMe123!"),
	}

	if cfg.bucket == "" || cfg.endpoint == "" || cfg.region == "" || cfg.accessKey == "" || cfg.secretKey == "" {
		return exampleConfig{}, errors.New("S3 example config values must not be empty")
	}

	return cfg, nil
}

func buildBucketConfig(cfg exampleConfig) s3.Config {
	endpoint := cfg.endpoint
	if endpoint != "" && endpoint[:4] != "http" {
		endpoint = "http://" + endpoint
	}
	return s3.Config{
		Bucket:       cfg.bucket,
		Endpoint:     endpoint,
		Region:       cfg.region,
		AccessKey:    cfg.accessKey,
		SecretKey:    cfg.secretKey,
		UsePathStyle: true,
	}
}

func ensureBucketReady(ctx context.Context, cfg exampleConfig) error {
	var lastErr error
	for attempt := 1; ; attempt++ {
		if err := ensureBucket(ctx, cfg); err == nil {
			return nil
		} else {
			lastErr = err
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out waiting for RustFS bucket readiness: %w", lastErr)
		case <-time.After(time.Second):
		}
	}
}

func ensureBucket(ctx context.Context, cfg exampleConfig) error {
	client, err := minio.New(cfg.endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.accessKey, cfg.secretKey, ""),
		Secure: false,
		Region: cfg.region,
	})
	if err != nil {
		return err
	}

	exists, err := client.BucketExists(ctx, cfg.bucket)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}

	if err := client.MakeBucket(ctx, cfg.bucket, minio.MakeBucketOptions{Region: cfg.region}); err != nil {
		exists, existsErr := client.BucketExists(ctx, cfg.bucket)
		if existsErr == nil && exists {
			return nil
		}
		return err
	}

	return nil
}

func getenvDefault(getenv func(string) string, key string, fallback string) string {
	if value := getenv(key); value != "" {
		return value
	}
	return fallback
}

func fatal(logger *slog.Logger, msg string, err error) {
	logger.Error(msg, "err", err)
	os.Exit(1)
}

type loggingRoundTripper struct {
	next http.RoundTripper
}

func (l *loggingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	logger.Debug("request start", "method", req.Method, "url", req.URL.String())
	start := time.Now()
	resp, err := l.next.RoundTrip(req)
	if err != nil {
		logger.Error("request failed", "err", err, "duration", time.Since(start))
		return nil, err
	}
	logger.Debug("request complete", "status", resp.Status, "duration", time.Since(start))
	return resp, nil
}
