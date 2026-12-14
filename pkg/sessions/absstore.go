package sessions

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
)

// ABSStore implements Store over Azure Blob Storage using DefaultAzureCredential
// (Azure Workload Identity via the hub ServiceAccount's federated token
// credential annotation on AKS). Unlike GCSStore it has no server-side compose:
// Blob Storage cannot compose multiple source blobs remotely, so Compose
// streams the sources client-side through a single block-blob upload with
// bounded memory — the same proven pattern as DirStore.Compose and S3Store.
type ABSStore struct {
	client    *azblob.Client
	container string
}

// ABSStoreOption configures NewABSStore.
type ABSStoreOption func(*absStoreOptions)

type absStoreOptions struct {
	endpoint     string
	credential   azcore.TokenCredential
	insecureHTTP bool
}

// WithABSEndpoint overrides the blob service endpoint URL. Used for
// Azurite-style local testing (e.g. http://127.0.0.1:10000/devstoreaccount1);
// empty keeps the accountURL passed to NewABSStore.
func WithABSEndpoint(endpoint string) ABSStoreOption {
	return func(o *absStoreOptions) { o.endpoint = endpoint }
}

// WithABSCredential overrides the token credential (default:
// azidentity.DefaultAzureCredential()). Intended for tests.
func WithABSCredential(cred azcore.TokenCredential) ABSStoreOption {
	return func(o *absStoreOptions) { o.credential = cred }
}

// WithABSInsecureHTTP permits bearer-token requests over plaintext HTTP.
// Bearer auth over HTTP is rejected by the SDK by default; enable it only for
// local Azurite-style test endpoints, never against real Azure Storage.
func WithABSInsecureHTTP(allow bool) ABSStoreOption {
	return func(o *absStoreOptions) { o.insecureHTTP = allow }
}

// NewABSStore creates an ABSStore backed by container under accountURL using
// DefaultAzureCredential (Workload Identity / client secret / managed identity,
// whatever DefaultAzureCredential resolves in the hub's environment). The
// optional endpoint override supports Azurite-style local testing.
func NewABSStore(ctx context.Context, accountURL, container string, opts ...ABSStoreOption) (*ABSStore, error) {
	var o absStoreOptions
	for _, opt := range opts {
		opt(&o)
	}
	endpoint := accountURL
	if o.endpoint != "" {
		endpoint = o.endpoint
	}
	cred := o.credential
	if cred == nil {
		var cerr error
		cred, cerr = azidentity.NewDefaultAzureCredential(nil)
		if cerr != nil {
			return nil, fmt.Errorf("abs default credential: %w", cerr)
		}
	}
	var clientOpts *azblob.ClientOptions
	if o.insecureHTTP {
		clientOpts = &azblob.ClientOptions{
			ClientOptions: azcore.ClientOptions{InsecureAllowCredentialWithHTTP: true},
		}
	}
	client, err := azblob.NewClient(endpoint, cred, clientOpts)
	if err != nil {
		return nil, fmt.Errorf("create abs client: %w", err)
	}
	return &ABSStore{client: client, container: container}, nil
}

// Put writes data to key as a block blob.
func (a *ABSStore) Put(ctx context.Context, key string, data []byte, contentType string) error {
	var opts *azblob.UploadBufferOptions
	if contentType != "" {
		opts = &azblob.UploadBufferOptions{
			HTTPHeaders: &blob.HTTPHeaders{BlobContentType: &contentType},
		}
	}
	if _, err := a.client.UploadBuffer(ctx, a.container, key, data, opts); err != nil {
		return fmt.Errorf("abs put %s: %w", key, err)
	}
	return nil
}

// Get returns the blob stored at key, mapping blob-not-found responses to
// ErrNotFound. Container-level failures (a misnamed --abs-container) stay
// loud, mirroring GCSStore/S3Store.
func (a *ABSStore) Get(ctx context.Context, key string) ([]byte, error) {
	dl, err := a.client.DownloadStream(ctx, a.container, key, nil)
	if err != nil {
		if isABSNotFound(err) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("abs get %s: %w", key, err)
	}
	defer func() { _ = dl.Body.Close() }()
	b, err := io.ReadAll(dl.Body)
	if err != nil {
		return nil, fmt.Errorf("abs read %s: %w", key, err)
	}
	return b, nil
}

// List returns all blob names under prefix, sorted.
func (a *ABSStore) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	opts := &azblob.ListBlobsFlatOptions{Prefix: &prefix}
	pager := a.client.NewListBlobsFlatPager(a.container, opts)
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("abs list %s: %w", prefix, err)
		}
		if page.Segment != nil {
			for _, item := range page.Segment.BlobItems {
				if item.Name != nil {
					keys = append(keys, *item.Name)
				}
			}
		}
	}
	sort.Strings(keys)
	return keys, nil
}

// Delete removes key; deleting a missing blob is not an error (mirrors
// GCSStore.Delete).
func (a *ABSStore) Delete(ctx context.Context, key string) error {
	_, err := a.client.DeleteBlob(ctx, a.container, key, nil)
	if err != nil && !isABSNotFound(err) {
		return fmt.Errorf("abs delete %s: %w", key, err)
	}
	return nil
}

// Compose concatenates srcKeys into dstKey client-side. Blob Storage has no
// server-side multi-object compose, so the concatenated stream is streamed
// through a single UploadStream block-blob writer with bounded memory (fixed
// block buffers), the same model as DirStore.Compose and S3Store.Compose.
// Sources are RFC 1952 gzip members (see ComposeSession), whose concatenation
// is a valid gzip stream.
func (a *ABSStore) Compose(ctx context.Context, dstKey string, srcKeys []string, contentType string) error {
	if len(srcKeys) == 0 {
		return nil
	}
	readers := make([]io.Reader, 0, len(srcKeys))
	var closes []io.ReadCloser
	cleanup := func() {
		for _, c := range closes {
			_ = c.Close()
		}
	}
	defer cleanup()
	for _, k := range srcKeys {
		dl, err := a.client.DownloadStream(ctx, a.container, k, nil)
		if err != nil {
			if isABSNotFound(err) {
				return ErrNotFound
			}
			return fmt.Errorf("compose read %s: %w", k, err)
		}
		closes = append(closes, dl.Body)
		readers = append(readers, dl.Body)
	}
	opts := &azblob.UploadStreamOptions{BlockSize: absComposeBlockSize, Concurrency: 1}
	if contentType != "" {
		opts.HTTPHeaders = &blob.HTTPHeaders{BlobContentType: &contentType}
	}
	if _, err := a.client.UploadStream(ctx, a.container, dstKey, io.MultiReader(readers...), opts); err != nil {
		return fmt.Errorf("abs compose %s: %w", dstKey, err)
	}
	return nil
}

// absComposeBlockSize is the UploadStream block size used by Compose. 4 MiB
// keeps peak upload memory (one block in flight, Concurrency 1) small while
// still amortizing per-block request overhead.
const absComposeBlockSize = 4 << 20 // 4 MiB

// isABSNotFound reports whether err is a blob-level not-found response
// (404 BlobNotFound), mirroring GCSStore's storage.ErrObjectNotExist mapping.
// Container-level failures (ContainerNotFound, e.g. a misnamed
// --abs-container) are deliberately excluded: they must stay loud
// configuration errors, not be mapped to a silently missing session.
func isABSNotFound(err error) bool {
	if err == nil {
		return false
	}
	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) || respErr.StatusCode != 404 {
		return false
	}
	return respErr.ErrorCode == "BlobNotFound"
}
