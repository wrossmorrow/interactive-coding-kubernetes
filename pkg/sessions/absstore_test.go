package sessions

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
)

// fakeABS is an httptest-backed in-memory Azure Blob Storage subset: PutBlob,
// GetBlob, DeleteBlob, ListBlobs (flat list with marker pagination) plus the
// block-blob staging pair UploadStream relies on (PutBlock + PutBlockList).
// Paths are path-style: /<container>/<blob key>.
type fakeABS struct {
	mu       sync.Mutex
	objs     map[string][]byte
	types    map[string]string
	blocks   map[string][]byte // staged blocks, keyed by blockid query value
	pageSize int               // blobs per list page; exercises the pager
	server   *httptest.Server
}

// fakeABSCredential is an azcore.TokenCredential stub: the fake endpoint does
// not validate the bearer token it authorizes requests with.
type fakeABSCredential struct{}

func (fakeABSCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "fake-token", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

func newFakeABS(t *testing.T) *fakeABS {
	t.Helper()
	f := &fakeABS{
		objs:     map[string][]byte{},
		types:    map[string]string{},
		blocks:   map[string][]byte{},
		pageSize: 2,
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeABS) handle(w http.ResponseWriter, r *http.Request) {
	// Path is /<container>/<key...>; container-less GET lists.
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.SplitN(trimmed, "/", 2)
	container := parts[0]
	key := ""
	if len(parts) > 1 {
		key = parts[1]
	}
	comp := r.URL.Query().Get("comp")
	switch {
	case r.Method == http.MethodGet && key == "" && comp == "list":
		f.handleList(w, r, container)
	case r.Method == http.MethodPut && key == "" && comp == "list":
		w.WriteHeader(http.StatusMethodNotAllowed)
	case r.Method == http.MethodPut && comp == "block":
		f.handlePutBlock(w, r)
	case r.Method == http.MethodPut && comp == "blocklist":
		f.handlePutBlockList(w, r, key)
	case r.Method == http.MethodPut:
		f.handlePutBlob(w, r, key)
	case r.Method == http.MethodGet:
		f.handleGetBlob(w, r, key)
	case r.Method == http.MethodDelete:
		f.handleDeleteBlob(w, key)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (f *fakeABS) handleList(w http.ResponseWriter, r *http.Request, container string) {
	prefix := r.URL.Query().Get("prefix")
	marker := r.URL.Query().Get("marker")
	f.mu.Lock()
	var keys []string
	for k := range f.objs {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	f.mu.Unlock()
	// Marker semantics: continue strictly after the last returned key.
	var page []string
	for _, k := range keys {
		if marker == "" || k > marker {
			page = append(page, k)
			if len(page) == f.pageSize {
				break
			}
		}
	}
	next := ""
	if len(page) == f.pageSize && len(keys) > 0 {
		// More may remain past this page.
		if last := page[len(page)-1]; last < keys[len(keys)-1] {
			next = last
		}
	}
	var buf strings.Builder
	_, _ = fmt.Fprintf(&buf, xml.Header+`<EnumerationResults ServiceEndpoint="%s" ContainerName="%s">`, f.server.URL, container)
	_, _ = fmt.Fprintf(&buf, "<Prefix>%s</Prefix><Marker>%s</Marker><Blobs>", prefix, marker)
	for _, k := range page {
		f.mu.Lock()
		size := len(f.objs[k])
		f.mu.Unlock()
		_, _ = fmt.Fprintf(&buf, `<Blob><Name>%s</Name><Properties><Content-Length>%d</Content-Length></Properties></Blob>`, k, size)
	}
	_, _ = io.WriteString(&buf, `</Blobs>`)
	if next != "" {
		_, _ = fmt.Fprintf(&buf, "<NextMarker>%s</NextMarker>", next)
	} else {
		_, _ = io.WriteString(&buf, "<NextMarker />")
	}
	_, _ = io.WriteString(&buf, `</EnumerationResults>`)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, buf.String())
}

func (f *fakeABS) handlePutBlock(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.blocks[r.URL.Query().Get("blockid")] = body
	f.mu.Unlock()
	w.WriteHeader(http.StatusCreated)
}

type fakeBlockList struct {
	Latest      []string `xml:"Latest"`
	Uncommitted []string `xml:"Uncommitted"`
}

func (f *fakeABS) handlePutBlockList(w http.ResponseWriter, r *http.Request, key string) {
	var list fakeBlockList
	if err := xml.NewDecoder(r.Body).Decode(&list); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	// The service concatenates Uncommitted blocks followed by Latest blocks.
	var out []byte
	f.mu.Lock()
	for _, id := range append(append([]string{}, list.Uncommitted...), list.Latest...) {
		b, ok := f.blocks[id]
		if !ok {
			f.mu.Unlock()
			writeABSStorageError(w, http.StatusBadRequest, "InvalidBlockList")
			return
		}
		out = append(out, b...)
		delete(f.blocks, id)
	}
	f.mu.Unlock()
	f.mu.Lock()
	f.objs[key] = out
	if ct := r.Header.Get("x-ms-blob-content-type"); ct != "" {
		f.types[key] = ct
	}
	f.mu.Unlock()
	w.WriteHeader(http.StatusCreated)
}

func (f *fakeABS) handlePutBlob(w http.ResponseWriter, r *http.Request, key string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.objs[key] = body
	if ct := r.Header.Get("x-ms-blob-content-type"); ct != "" {
		f.types[key] = ct
	} else {
		delete(f.types, key)
	}
	f.mu.Unlock()
	w.Header().Set("ETag", `"fake-etag"`)
	w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
	w.WriteHeader(http.StatusCreated)
}

func (f *fakeABS) handleGetBlob(w http.ResponseWriter, r *http.Request, key string) {
	f.mu.Lock()
	b, ok := f.objs[key]
	ct := f.types[key]
	f.mu.Unlock()
	if !ok {
		// Not what real Blob Storage does for missing containers (it answers
		// ContainerNotFound), but exercises the not-found mapping paths.
		writeABSStorageError(w, http.StatusNotFound, "BlobNotFound")
		return
	}
	w.Header().Set("x-ms-blob-type", "BlockBlob")
	if ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b)
}

func (f *fakeABS) handleDeleteBlob(w http.ResponseWriter, key string) {
	f.mu.Lock()
	_, ok := f.objs[key]
	delete(f.objs, key)
	delete(f.types, key)
	f.mu.Unlock()
	if !ok {
		// Real Blob Storage answers 202 unconditionally; the 404 exercises
		// the idempotent-delete mapping in ABSStore.Delete.
		writeABSStorageError(w, http.StatusNotFound, "BlobNotFound")
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func writeABSStorageError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("x-ms-error-code", code)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, xml.Header+`<Error><Code>`+code+`</Code><Message>`+code+`</Message></Error>`)
}

// newTestABSStore returns an ABSStore pointed at the fake endpoint.
func newTestABSStore(t *testing.T, f *fakeABS) *ABSStore {
	t.Helper()
	store, err := NewABSStore(context.Background(), "https://fakeaccount.blob.core.windows.net", "test-container",
		WithABSCredential(fakeABSCredential{}), WithABSEndpoint(f.server.URL), WithABSInsecureHTTP(true))
	if err != nil {
		t.Fatalf("NewABSStore: %v", err)
	}
	return store
}

func TestABSStorePutGetRoundTrip(t *testing.T) {
	f := newFakeABS(t)
	store := newTestABSStore(t, f)
	ctx := context.Background()

	if err := store.Put(ctx, "sessions/s1/metadata.json", []byte(`{"id":"s1"}`), "application/json"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := store.Get(ctx, "sessions/s1/metadata.json")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != `{"id":"s1"}` {
		t.Fatalf("Get = %q, want %q", got, `{"id":"s1"}`)
	}
	if ct := f.types["sessions/s1/metadata.json"]; ct != "application/json" {
		t.Fatalf("stored content type = %q, want application/json", ct)
	}
}

func TestABSStoreGetNotFound(t *testing.T) {
	f := newFakeABS(t)
	store := newTestABSStore(t, f)
	_, err := store.Get(context.Background(), "missing/key")
	if err != ErrNotFound {
		t.Fatalf("Get on missing blob: got %v, want ErrNotFound", err)
	}
}

func TestIsABSNotFound(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"non-response error", fmt.Errorf("boom"), false},
		{"404 BlobNotFound", &azcore.ResponseError{StatusCode: 404, ErrorCode: "BlobNotFound"}, true},
		{"404 ContainerNotFound is not blob-not-found", &azcore.ResponseError{StatusCode: 404, ErrorCode: "ContainerNotFound"}, false},
		{"500 BlobNotFound is not not-found", &azcore.ResponseError{StatusCode: 500, ErrorCode: "BlobNotFound"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isABSNotFound(tc.err); got != tc.want {
				t.Fatalf("isABSNotFound(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestABSStoreGetContainerNotFoundStaysLoud(t *testing.T) {
	// A nonexistent/misnamed container surfaces as 404 ContainerNotFound; it
	// must not be mapped to ErrNotFound, so bad --abs-container config stays
	// loud (mirrors the S3 NoSuchBucket guard).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeABSStorageError(w, http.StatusNotFound, "ContainerNotFound")
	}))
	t.Cleanup(srv.Close)
	store, err := NewABSStore(context.Background(), "https://fakeaccount.blob.core.windows.net", "misnamed",
		WithABSCredential(fakeABSCredential{}), WithABSEndpoint(srv.URL), WithABSInsecureHTTP(true))
	if err != nil {
		t.Fatalf("NewABSStore: %v", err)
	}
	_, err = store.Get(context.Background(), "sessions/s1/metadata.json")
	if err == nil {
		t.Fatal("Get on missing container: got nil error, want loud failure")
	}
	if err == ErrNotFound {
		t.Fatalf("Get on missing container mapped to ErrNotFound: %v", err)
	}
}

func TestABSStoreListSortedAndPaginated(t *testing.T) {
	f := newFakeABS(t) // pageSize 2 forces pager continuation
	store := newTestABSStore(t, f)
	ctx := context.Background()
	for _, k := range []string{
		"sessions/s1/part-1.jsonl.gz", "sessions/s1/part-0.jsonl.gz",
		"sessions/s2/metadata.json", "sessions/s3/metadata.json", "other/blob",
	} {
		if err := store.Put(ctx, k, []byte("x"), PartContentType); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	keys, err := store.List(ctx, "sessions/s1/")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	want := []string{"sessions/s1/part-0.jsonl.gz", "sessions/s1/part-1.jsonl.gz"}
	if len(keys) != len(want) || keys[0] != want[0] || keys[1] != want[1] {
		t.Fatalf("List = %v, want %v", keys, want)
	}
	all, err := store.List(ctx, "")
	if err != nil {
		t.Fatalf("List(''): %v", err)
	}
	if len(all) != 5 {
		t.Fatalf("List('') = %v (%d keys), want 5", all, len(all))
	}
	if !sort.StringsAreSorted(all) {
		t.Fatalf("List('') not sorted: %v", all)
	}
}

func TestABSStoreDeleteIdempotent(t *testing.T) {
	f := newFakeABS(t)
	store := newTestABSStore(t, f)
	ctx := context.Background()
	if err := store.Put(ctx, "k", []byte("v"), ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := store.Delete(ctx, "k"); err != nil {
		t.Fatalf("Delete existing: %v", err)
	}
	if err := store.Delete(ctx, "k"); err != nil {
		t.Fatalf("Delete missing (idempotent): got %v, want nil", err)
	}
	if _, err := store.Get(ctx, "k"); err != ErrNotFound {
		t.Fatalf("Get after delete: got %v, want ErrNotFound", err)
	}
}

func TestABSStoreComposeConcatenatesGzipMembers(t *testing.T) {
	f := newFakeABS(t)
	store := newTestABSStore(t, f)
	ctx := context.Background()
	lines := []string{"line-0\n", "line-1\n", "line-2\n"}
	var want []byte
	srcs := make([]string, 0, len(lines))
	for i, l := range lines {
		m := gzipMember(t, l)
		k := "sessions/s1/part-" + strconv.Itoa(i) + ".jsonl.gz"
		if err := store.Put(ctx, k, m, PartContentType); err != nil {
			t.Fatalf("Put part %d: %v", i, err)
		}
		want = append(want, m...)
		srcs = append(srcs, k)
	}
	if err := store.Compose(ctx, "sessions/s1/compacted.jsonl.gz", srcs, PartContentType); err != nil {
		t.Fatalf("Compose: %v", err)
	}
	got, err := store.Get(ctx, "sessions/s1/compacted.jsonl.gz")
	if err != nil {
		t.Fatalf("Get compacted: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("compacted bytes differ from concatenation of members (len %d vs %d)", len(got), len(want))
	}
	// The concatenated stream must decompress member-by-member (valid gzip
	// concatenation, as ComposeSession relies on).
	zr, err := gzip.NewReader(bytes.NewReader(got))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	var out strings.Builder
	buf := make([]byte, 512)
	for {
		n, rerr := zr.Read(buf)
		if n > 0 {
			_, _ = out.Write(buf[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			t.Fatalf("decompress compacted stream: %v", rerr)
		}
	}
	if got := out.String(); got != "line-0\nline-1\nline-2\n" {
		t.Fatalf("decompressed = %q, want concatenated lines", got)
	}
	// The compacted blob carries the requested content type.
	if ct := f.types["sessions/s1/compacted.jsonl.gz"]; ct != PartContentType {
		t.Fatalf("compacted content type = %q, want %q", ct, PartContentType)
	}
}

func TestABSStoreComposeNoSources(t *testing.T) {
	f := newFakeABS(t)
	store := newTestABSStore(t, f)
	if err := store.Compose(context.Background(), "dst", nil, PartContentType); err != nil {
		t.Fatalf("Compose with no sources: %v", err)
	}
	if _, ok := f.objs["dst"]; ok {
		t.Fatal("Compose with no sources must not write the destination")
	}
}

func TestABSStoreComposeMissingSource(t *testing.T) {
	f := newFakeABS(t)
	store := newTestABSStore(t, f)
	if err := store.Put(context.Background(), "present", []byte("x"), ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	err := store.Compose(context.Background(), "dst", []string{"present", "missing"}, "")
	if err != ErrNotFound {
		t.Fatalf("Compose with missing source: got %v, want ErrNotFound", err)
	}
}
