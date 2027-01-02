package oss_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
	"github.com/mrchypark/daramjwee/pkg/store/objectstore/oss"
)

func TestOSSBackend_OperationsAndOptimizations(t *testing.T) {
	var (
		mu              sync.Mutex
		objects         = make(map[string][]byte)
		etags           = make(map[string]string)
		seq             = 0
		batchDeleteSeen bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		trimmed := strings.TrimPrefix(r.URL.Path, "/test-bucket")
		key := strings.TrimPrefix(trimmed, "/")

		// Batch delete: POST /test-bucket?delete
		if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
			batchDeleteSeen = true
			body, _ := io.ReadAll(r.Body)
			text := string(body)
			for k := range objects {
				if strings.Contains(text, "<Key>"+k+"</Key>") {
					delete(objects, k)
					delete(etags, k)
				}
			}
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult></DeleteResult>`))
			return
		}

		// ListObjectsV2: GET /test-bucket?list-type=2
		if r.Method == http.MethodGet && key == "" && r.URL.Query().Get("list-type") == "2" {
			prefix := r.URL.Query().Get("prefix")
			var sb strings.Builder
			sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated>`)
			for k, v := range objects {
				if strings.HasPrefix(k, prefix) {
					fmt.Fprintf(&sb, "<Contents><Key>%s</Key><Size>%d</Size><ETag>%s</ETag></Contents>", k, len(v), etags[k])
				}
			}
			sb.WriteString(`</ListBucketResult>`)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(sb.String()))
			return
		}

		switch r.Method {
		case http.MethodPut:
			if strings.EqualFold(r.Header.Get("x-oss-forbid-overwrite"), "true") {
				if _, exists := objects[key]; exists {
					w.WriteHeader(http.StatusConflict)
					_, _ = w.Write([]byte(`<Error><Code>FileAlreadyExists</Code></Error>`))
					return
				}
			}
			if ifMatch := r.Header.Get("If-Match"); ifMatch != "" {
				if cur, exists := etags[key]; !exists || cur != ifMatch {
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code></Error>`))
					return
				}
			}
			data, _ := io.ReadAll(r.Body)
			seq++
			etag := fmt.Sprintf(`"oss-etag-%d"`, seq)
			objects[key] = data
			etags[key] = etag
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)

		case http.MethodHead:
			data, exists := objects[key]
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("ETag", etags[key])
			w.WriteHeader(http.StatusOK)

		case http.MethodGet:
			data, exists := objects[key]
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
				return
			}
			if rng := r.Header.Get("Range"); rng != "" {
				var start, end int
				_, _ = fmt.Sscanf(rng, "bytes=%d-%d", &start, &end)
				if end >= len(data) {
					end = len(data) - 1
				}
				slice := data[start : end+1]
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(slice)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("ETag", etags[key])
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)

		case http.MethodDelete:
			delete(objects, key)
			delete(etags, key)
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	b, err := oss.New(ctx, oss.Config{
		Bucket:          "test-bucket",
		Region:          "cn-hangzhou",
		Endpoint:        srv.URL,
		AccessKeyID:     "ak",
		AccessKeySecret: "sk",
		UsePathStyle:    true,
		DisableCRC64:    true,
	})
	if err != nil {
		t.Fatalf("oss.New failed: %v", err)
	}
	defer b.Close()

	_, err = b.Get(ctx, "missing")
	if !b.IsNotFound(err) {
		t.Fatalf("expected NotFound, got %v", err)
	}

	payload := []byte("0123456789")
	if err := b.Upload(ctx, "dir/k1", bytes.NewReader(payload), objectstore.WithIfNotExists(), objectstore.WithContentSize(int64(len(payload)))); err != nil {
		t.Fatalf("upload k1 failed: %v", err)
	}
	err = b.Upload(ctx, "dir/k1", bytes.NewReader(payload), objectstore.WithIfNotExists(), objectstore.WithContentSize(int64(len(payload))))
	if !b.IsConditionNotMet(err) {
		t.Fatalf("expected ConditionNotMet on duplicate IfNotExists, got %v", err)
	}

	attrs, err := b.Attributes(ctx, "dir/k1")
	if err != nil || attrs.Version == nil || attrs.Version.Type != objectstore.VersionETag {
		t.Fatalf("unexpected attrs: %+v, err=%v", attrs, err)
	}
	updated := []byte("abcdefghij")
	if err := b.Upload(ctx, "dir/k1", bytes.NewReader(updated), objectstore.WithIfMatch(attrs.Version), objectstore.WithContentSize(int64(len(updated)))); err != nil {
		t.Fatalf("IfMatch upload failed: %v", err)
	}
	err = b.Upload(ctx, "dir/k1", bytes.NewReader(updated), objectstore.WithIfMatch(attrs.Version), objectstore.WithContentSize(int64(len(updated))))
	if !b.IsConditionNotMet(err) {
		t.Fatalf("expected ConditionNotMet on stale IfMatch, got %v", err)
	}

	rc, err := b.GetRange(ctx, "dir/k1", 2, 4)
	if err != nil {
		t.Fatalf("GetRange failed: %v", err)
	}
	gotRange, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(gotRange) != "cdef" {
		t.Fatalf("unexpected range data: %q", string(gotRange))
	}

	if err := b.Upload(ctx, "dir/k2", bytes.NewReader([]byte("x")), objectstore.WithContentSize(1)); err != nil {
		t.Fatalf("upload k2 failed: %v", err)
	}
	var listed []string
	if err := b.Iter(ctx, "dir/", func(name string) error {
		listed = append(listed, name)
		return nil
	}); err != nil {
		t.Fatalf("Iter failed: %v", err)
	}
	if len(listed) != 2 {
		t.Fatalf("expected 2 listed objects, got %v", listed)
	}

	failed, err := b.DeleteBatch(ctx, []string{"dir/k1", "dir/k2"})
	if err != nil || len(failed) != 0 || !batchDeleteSeen {
		t.Fatalf("DeleteBatch failed: err=%v failed=%v batchDeleteSeen=%v", err, failed, batchDeleteSeen)
	}
}
