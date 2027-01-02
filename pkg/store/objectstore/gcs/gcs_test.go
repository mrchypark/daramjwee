package gcs_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/mrchypark/daramjwee/pkg/store/objectstore"
	"github.com/mrchypark/daramjwee/pkg/store/objectstore/gcs"
)

func TestGCSBackend_OperationsAndOptimizations(t *testing.T) {
	var (
		mu             sync.Mutex
		objects        = make(map[string][]byte)
		gens           = make(map[string]int64)
		seq            int64
		projectionSeen string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		// Upload endpoint: POST /upload/storage/v1/b/test-bucket/o
		if r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/b/test-bucket/o") {
			name := r.URL.Query().Get("name")
			var data []byte
			ct := r.Header.Get("Content-Type")
			if mediaType, params, err := mime.ParseMediaType(ct); err == nil && strings.HasPrefix(mediaType, "multipart/") {
				mr := multipart.NewReader(r.Body, params["boundary"])
				for {
					p, err := mr.NextPart()
					if err != nil {
						break
					}
					partBytes, _ := io.ReadAll(p)
					if p.Header.Get("Content-Type") == "application/json" && name == "" {
						var meta struct {
							Name string `json:"name"`
						}
						_ = json.Unmarshal(partBytes, &meta)
						name = meta.Name
					} else {
						data = partBytes
					}
				}
			} else {
				data, _ = io.ReadAll(r.Body)
			}

			if genMatch := r.URL.Query().Get("ifGenerationMatch"); genMatch != "" {
				curGen, exists := gens[name]
				if genMatch == "0" && exists {
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = w.Write([]byte(`{"error":{"code":412,"message":"precondition failed"}}`))
					return
				}
				if genMatch != "0" && (!exists || fmt.Sprintf("%d", curGen) != genMatch) {
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = w.Write([]byte(`{"error":{"code":412,"message":"precondition failed"}}`))
					return
				}
			}

			seq++
			objects[name] = data
			gens[name] = seq
			var crcBuf [4]byte
			binary.BigEndian.PutUint32(crcBuf[:], crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)))
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       name,
				"bucket":     "test-bucket",
				"generation": fmt.Sprintf("%d", seq),
				"size":       fmt.Sprintf("%d", len(data)),
				"crc32c":     base64.StdEncoding.EncodeToString(crcBuf[:]),
			})
			return
		}

		// List objects: GET /b/test-bucket/o
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/b/test-bucket/o") {
			projectionSeen = r.URL.Query().Get("projection")
			prefix := r.URL.Query().Get("prefix")
			items := make([]map[string]any, 0)
			for k, v := range objects {
				if strings.HasPrefix(k, prefix) {
					items = append(items, map[string]any{
						"name":       k,
						"bucket":     "test-bucket",
						"generation": fmt.Sprintf("%d", gens[k]),
						"size":       fmt.Sprintf("%d", len(v)),
					})
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}

		// Object operations: /b/test-bucket/o/<encodedName> or /test-bucket/<name>
		var key string
		if idx := strings.Index(r.URL.Path, "/b/test-bucket/o/"); idx >= 0 {
			raw := r.URL.Path[idx+len("/b/test-bucket/o/"):]
			key, _ = url.PathUnescape(raw)
		} else if strings.HasPrefix(r.URL.Path, "/test-bucket/") {
			key = strings.TrimPrefix(r.URL.Path, "/test-bucket/")
		}

		switch r.Method {
		case http.MethodGet:
			data, exists := objects[key]
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":{"code":404,"message":"not found"}}`))
				return
			}
			if r.URL.Query().Get("alt") == "media" || strings.HasPrefix(r.URL.Path, "/test-bucket/") {
				if rng := r.Header.Get("Range"); rng != "" {
					var start, end int
					_, _ = fmt.Sscanf(rng, "bytes=%d-%d", &start, &end)
					if end >= len(data) {
						end = len(data) - 1
					}
					slice := data[start : end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(data)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       key,
				"bucket":     "test-bucket",
				"generation": fmt.Sprintf("%d", gens[key]),
				"size":       fmt.Sprintf("%d", len(data)),
			})

		case http.MethodDelete:
			if _, exists := objects[key]; !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			delete(objects, key)
			delete(gens, key)
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	b, err := gcs.New(ctx, gcs.Config{
		Bucket:                "test-bucket",
		Endpoint:              srv.URL + "/storage/v1/",
		WithoutAuthentication: true,
	})
	if err != nil {
		t.Fatalf("gcs.New failed: %v", err)
	}
	defer b.Close()

	// NotFound
	_, err = b.Get(ctx, "missing")
	if !b.IsNotFound(err) {
		t.Fatalf("expected NotFound, got %v", err)
	}

	// Single-shot upload with IfNotExists
	payload := []byte("0123456789")
	if err := b.Upload(ctx, "dir/k1", bytes.NewReader(payload), objectstore.WithIfNotExists(), objectstore.WithContentSize(int64(len(payload)))); err != nil {
		t.Fatalf("upload k1 failed: %v", err)
	}
	err = b.Upload(ctx, "dir/k1", bytes.NewReader(payload), objectstore.WithIfNotExists(), objectstore.WithContentSize(int64(len(payload))))
	if !b.IsConditionNotMet(err) {
		t.Fatalf("expected ConditionNotMet on duplicate IfNotExists, got %v", err)
	}

	// Attributes -> VersionGeneration + IfMatch
	attrs, err := b.Attributes(ctx, "dir/k1")
	if err != nil || attrs.Version == nil || attrs.Version.Type != objectstore.VersionGeneration {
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

	// GetRange
	rc, err := b.GetRange(ctx, "dir/k1", 2, 4)
	if err != nil {
		t.Fatalf("GetRange failed: %v", err)
	}
	gotRange, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(gotRange) != "cdef" {
		t.Fatalf("unexpected range data: %q", string(gotRange))
	}

	// Iter checks ProjectionNoACL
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
	if len(listed) != 2 || projectionSeen != "noAcl" {
		t.Fatalf("unexpected iter result: listed=%v projection=%q", listed, projectionSeen)
	}

	// Parallel DeleteBatch
	failed, err := b.DeleteBatch(ctx, []string{"dir/k1", "dir/k2", "dir/missing"})
	if err != nil || len(failed) != 0 {
		t.Fatalf("DeleteBatch failed: err=%v failed=%v", err, failed)
	}
}
