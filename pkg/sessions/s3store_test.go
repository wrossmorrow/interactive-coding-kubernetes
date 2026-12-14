package sessions

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	httpresp "github.com/aws/smithy-go/transport/http"
)

// fakeS3 is an httptest-backed in-memory S3 subset (path-style): PUT/GET/DELETE
// object plus ListObjectsV2 (list-type=2). It decodes the aws-chunked transfer
// encoding the SDK uses when the object size is not known up front (Compose).
type fakeS3 struct {
	mu     sync.Mutex
	objs   map[string][]byte
	types  map[string]string
	reqs   []s3Req // recorded requests (method, key, x-amz-content-sha256)
	server *httptest.Server
}

type s3Req struct {
	method   string
	key      string
	payloadH string // x-amz-content-sha256 header value
}

func newFakeS3(t *testing.T) *fakeS3 {
	t.Helper()
	f := &fakeS3{objs: map[string][]byte{}, types: map[string]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/test-bucket", f.handle) // list (path-style root)
	mux.HandleFunc("/test-bucket/", f.handle)
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeS3) handle(w http.ResponseWriter, r *http.Request) {
	// Path-style: /test-bucket/<key> for objects, /test-bucket for list.
	key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/test-bucket"), "/")
	f.mu.Lock()
	f.reqs = append(f.reqs, s3Req{method: r.Method, key: key, payloadH: r.Header.Get("X-Amz-Content-Sha256")})
	f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && key == "" && r.URL.Query().Get("list-type") == "2":
		f.handleList(w, r)
	case r.Method == http.MethodPut:
		f.handlePut(w, r, key)
	case r.Method == http.MethodGet:
		f.handleGet(w, key)
	case r.Method == http.MethodDelete:
		f.handleDelete(w, key)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (f *fakeS3) handleList(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	f.mu.Lock()
	var keys []string
	for k := range f.objs {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	f.mu.Unlock()
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, xml.Header+`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test-bucket</Name><Prefix>`+
		prefix+`</Prefix><IsTruncated>false</IsTruncated>`)
	for _, k := range keys {
		_, _ = io.WriteString(w, `<Contents><Key>`+k+`</Key></Contents>`)
	}
	_, _ = io.WriteString(w, `</ListBucketResult>`)
}

func (f *fakeS3) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	body, err := readS3Body(r)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.objs[key] = body
	if ct := r.Header.Get("Content-Type"); ct != "" {
		f.types[key] = ct
	} else {
		delete(f.types, key)
	}
	f.mu.Unlock()
	w.Header().Set("ETag", `"fake-etag"`)
	w.WriteHeader(http.StatusOK)
}

func (f *fakeS3) handleGet(w http.ResponseWriter, key string) {
	f.mu.Lock()
	b, ok := f.objs[key]
	ct := f.types[key]
	f.mu.Unlock()
	if !ok {
		writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		return
	}
	if ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b)
}

func (f *fakeS3) handleDelete(w http.ResponseWriter, key string) {
	f.mu.Lock()
	_, ok := f.objs[key]
	delete(f.objs, key)
	delete(f.types, key)
	f.mu.Unlock()
	if !ok {
		// Not what real S3 does (it always answers 204), but exercises the
		// not-found mapping in S3Store.Delete.
		writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func writeS3Error(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, xml.Header+`<Error><Code>`+code+`</Code><Message>`+message+`</Message></Error>`)
}

// readS3Body reads a request body, decoding the aws-chunked framing the SDK
// emits when the payload is stream-signed (hex-length chunk headers of the
// form "<n>[;chunk-signature=...]", terminating 0-chunk, optional trailers).
func readS3Body(r *http.Request) ([]byte, error) {
	if r.Header.Get("Content-Encoding") != "aws-chunked" {
		return io.ReadAll(r.Body)
	}
	br := bufio.NewReader(r.Body)
	var out []byte
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		meta := strings.TrimRight(line, "\r\n")
		if i := strings.Index(meta, ";"); i >= 0 {
			meta = meta[:i]
		}
		n, err := strconv.ParseInt(meta, 16, 64)
		if err != nil {
			return nil, err
		}
		if n == 0 {
			return out, nil // any trailers after the final chunk are ignored
		}
		buf := make([]byte, n)
		if _, err := io.ReadFull(br, buf); err != nil {
			return nil, err
		}
		if _, err := br.Discard(2); err != nil { // trailing CRLF after chunk data
			return nil, err
		}
		out = append(out, buf...)
	}
}

// newTestS3Store returns an S3Store pointed at the fake endpoint with static
// test credentials.
func newTestS3Store(t *testing.T, f *fakeS3) *S3Store {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDTESTING")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
	store, err := NewS3Store(context.Background(), "test-bucket",
		WithS3Endpoint(f.server.URL), WithS3ForcePathStyle(true))
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}
	return store
}

func TestS3StorePutGetRoundTrip(t *testing.T) {
	f := newFakeS3(t)
	store := newTestS3Store(t, f)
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

func TestS3StoreGetNotFound(t *testing.T) {
	f := newFakeS3(t)
	store := newTestS3Store(t, f)
	_, err := store.Get(context.Background(), "missing/key")
	if err != ErrNotFound {
		t.Fatalf("Get on missing key: got %v, want ErrNotFound", err)
	}
}

func TestIsS3NotFound(t *testing.T) {
	notFoundRespErr := &httpresp.ResponseError{Response: &httpresp.Response{Response: &http.Response{StatusCode: http.StatusNotFound}}}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"NoSuchKey modeled", &types.NoSuchKey{}, true},
		{"NotFound modeled", &types.NotFound{}, true},
		{"generic 404", notFoundRespErr, true},
		{"NoSuchBucket is not object-not-found", &types.NoSuchBucket{}, false},
		{"NoSuchBucket wrapped in 404 response error", &httpresp.ResponseError{
			Response: &httpresp.Response{Response: &http.Response{StatusCode: http.StatusNotFound}},
			Err:      &types.NoSuchBucket{},
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isS3NotFound(tc.err); got != tc.want {
				t.Fatalf("isS3NotFound(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestS3StoreGetNoSuchBucketStaysLoud(t *testing.T) {
	// A nonexistent/misnamed bucket surfaces as 404 NoSuchBucket; it must not
	// be mapped to ErrNotFound, so bad --s3-bucket config stays loud.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist.")
	}))
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDTESTING")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
	store, err := NewS3Store(context.Background(), "misnamed-bucket",
		WithS3Endpoint(srv.URL), WithS3ForcePathStyle(true))
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}
	_, err = store.Get(context.Background(), "sessions/s1/metadata.json")
	if err == nil {
		t.Fatal("Get on missing bucket: got nil error, want loud failure")
	}
	if errors.Is(err, ErrNotFound) {
		t.Fatalf("Get on missing bucket mapped to ErrNotFound: %v", err)
	}
	var noSuchBucket *types.NoSuchBucket
	if !errors.As(err, &noSuchBucket) {
		t.Fatalf("Get on missing bucket: got %v, want errors.As *types.NoSuchBucket", err)
	}
}

func TestS3StoreListSorted(t *testing.T) {
	f := newFakeS3(t)
	store := newTestS3Store(t, f)
	ctx := context.Background()
	for _, k := range []string{"sessions/s1/part-1.jsonl.gz", "sessions/s1/part-0.jsonl.gz", "sessions/s2/metadata.json"} {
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
	if err != nil || len(all) != 3 {
		t.Fatalf("List('') = %v (err %v), want 3 keys", all, err)
	}
}

func TestS3StoreDeleteIdempotent(t *testing.T) {
	f := newFakeS3(t)
	store := newTestS3Store(t, f)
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

// gzipMember returns data as a standalone RFC 1952 gzip member.
func gzipMember(t *testing.T, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(s)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func TestS3StoreComposeConcatenatesGzipMembers(t *testing.T) {
	f := newFakeS3(t)
	store := newTestS3Store(t, f)
	ctx := context.Background()
	lines := []string{"line-0\n", "line-1\n", "line-2\n"}
	var want []byte
	for i, l := range lines {
		m := gzipMember(t, l)
		if err := store.Put(ctx, "sessions/s1/part-"+strconv.Itoa(i)+".jsonl.gz", m, PartContentType); err != nil {
			t.Fatalf("Put part %d: %v", i, err)
		}
		want = append(want, m...)
	}
	if err := store.Compose(ctx, "sessions/s1/compacted.jsonl.gz",
		[]string{"sessions/s1/part-0.jsonl.gz", "sessions/s1/part-1.jsonl.gz", "sessions/s1/part-2.jsonl.gz"},
		PartContentType); err != nil {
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
}

func TestS3StoreComposeNoSources(t *testing.T) {
	f := newFakeS3(t)
	store := newTestS3Store(t, f)
	if err := store.Compose(context.Background(), "dst", nil, PartContentType); err != nil {
		t.Fatalf("Compose with no sources: %v", err)
	}
	if _, ok := f.objs["dst"]; ok {
		t.Fatal("Compose with no sources must not write the destination")
	}
}

func TestS3StoreComposeMissingSource(t *testing.T) {
	f := newFakeS3(t)
	store := newTestS3Store(t, f)
	if err := store.Put(context.Background(), "present", []byte("x"), ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	err := store.Compose(context.Background(), "dst", []string{"present", "missing"}, "")
	if err != ErrNotFound {
		t.Fatalf("Compose with missing source: got %v, want ErrNotFound", err)
	}
}

func TestS3StoreComposeScopesPrecomputedHashToPut(t *testing.T) {
	// Compose signs its GetObject calls with the normal empty-payload hash and
	// attaches the pre-computed concatenation hash to the PutObject only: a
	// stricter S3-compatible store validating x-amz-content-sha256 against the
	// (empty) GET payload must not see the compose hash on body-less Gets.
	const emptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	f := newFakeS3(t)
	store := newTestS3Store(t, f)
	ctx := context.Background()
	member := gzipMember(t, "line\n")
	if err := store.Put(ctx, "src", member, PartContentType); err != nil {
		t.Fatalf("Put: %v", err)
	}
	f.mu.Lock()
	f.reqs = nil // assert only on Compose's requests
	f.mu.Unlock()
	if err := store.Compose(ctx, "dst", []string{"src"}, PartContentType); err != nil {
		t.Fatalf("Compose: %v", err)
	}
	want := sha256.Sum256(member)
	var gets, puts int
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, rq := range f.reqs {
		switch rq.method {
		case http.MethodGet:
			gets++
			if rq.payloadH != emptySHA256 {
				t.Fatalf("Compose Get %s: x-amz-content-sha256 = %q, want empty-payload hash", rq.key, rq.payloadH)
			}
		case http.MethodPut:
			if rq.key != "dst" {
				continue
			}
			puts++
			if got := rq.payloadH; got != hex.EncodeToString(want[:]) {
				t.Fatalf("Compose Put dst: x-amz-content-sha256 = %q, want pre-computed hash %x", got, want)
			}
		}
	}
	if gets == 0 || puts != 1 {
		t.Fatalf("Compose issued %d Gets and %d Puts, want >=1 Get and exactly 1 Put", gets, puts)
	}
}
