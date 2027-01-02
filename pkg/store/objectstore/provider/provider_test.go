package provider_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore/provider"
)

func TestOpen_MemAlwaysRegistered(t *testing.T) {
	if !slices.Contains(provider.Registered(), "mem") {
		t.Fatalf("expected mem driver to be registered, got %v", provider.Registered())
	}
	b, err := provider.Open(context.Background(), provider.Config{Driver: "mem"})
	if err != nil {
		t.Fatalf("Open(mem) failed: %v", err)
	}
	defer b.Close()
}

func TestOpen_MissingDriverHint(t *testing.T) {
	_, err := provider.Open(context.Background(), provider.Config{Driver: "nonexistent"})
	if err == nil || !strings.Contains(err.Error(), "-tags=objectstore_nonexistent") {
		t.Fatalf("expected build-tag hint error, got %v", err)
	}
}
