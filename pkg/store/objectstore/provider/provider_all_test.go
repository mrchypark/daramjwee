//go:build objectstore_all

package provider_test

import (
	"slices"
	"testing"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore/provider"
)

func TestRegistered_AllTagIncludesEveryDriver(t *testing.T) {
	got := provider.Registered()
	want := []string{"azure", "gcs", "mem", "oss", "s3"}
	if !slices.Equal(got, want) {
		t.Fatalf("Registered() = %v, want %v", got, want)
	}
}
