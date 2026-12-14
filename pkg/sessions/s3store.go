package sessions

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"

	"github.com/aws/aws-sdk-go-v2/aws"
	signer "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithymw "github.com/aws/smithy-go/middleware"
	httpresp "github.com/aws/smithy-go/transport/http"
)

// S3Store implements Store over Amazon S3 or any S3-compatible object store
// (MinIO, Azurite, ...) using the SDK default credential chain — on EKS this
// is IRSA via the hub ServiceAccount's serviceAccount.annotations. Unlike
// GCSStore it has no server-side compose: S3 objects cannot be composed
// remotely, so Compose streams the sources client-side into a single Put.
type S3Store struct {
	client *s3.Client
	bucket string
}

// S3StoreOption configures NewS3Store.
type S3StoreOption func(*s3StoreOptions)

type s3StoreOptions struct {
	endpoint       string
	forcePathStyle bool
}

// WithS3Endpoint sets a custom S3-compatible endpoint URL (e.g. http://minio:9000).
func WithS3Endpoint(endpoint string) S3StoreOption {
	return func(o *s3StoreOptions) { o.endpoint = endpoint }
}

// WithS3ForcePathStyle enables path-style addressing (http://host/bucket/key),
// required by most MinIO/Azurite-style test targets without wildcard DNS.
func WithS3ForcePathStyle(force bool) S3StoreOption {
	return func(o *s3StoreOptions) { o.forcePathStyle = force }
}

// NewS3Store creates an S3Store backed by bucket using the SDK default
// credential chain (env vars, shared config, IRSA on EKS, ...). Optional
// endpoint and path-style overrides support S3-compatible test targets.
func NewS3Store(ctx context.Context, bucket string, opts ...S3StoreOption) (*S3Store, error) {
	var o s3StoreOptions
	for _, opt := range opts {
		opt(&o)
	}
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}
	var clientOpts []func(*s3.Options)
	if o.endpoint != "" {
		clientOpts = append(clientOpts, func(op *s3.Options) {
			op.BaseEndpoint = aws.String(o.endpoint)
		})
	}
	clientOpts = append(clientOpts, func(op *s3.Options) {
		// Disable the SDK's optional CRC32 request checksums: Compose streams
		// an unseekable concatenated body (header checksums require a seekable
		// stream), and S3-compatible endpoints vary in checksum support.
		// TLS-verified transfers still provide integrity.
		op.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		// Allow Compose to hand a pre-computed payload SHA-256 through the
		// stack (invokeOperation clears caller-provided stack values, so the
		// signer.SetPayloadHash context trick alone does not survive).
		op.APIOptions = append(op.APIOptions, func(stack *smithymw.Stack) error {
			return stack.Finalize.Add(precomputedPayloadHash{}, smithymw.Before)
		})
	})
	if o.forcePathStyle {
		clientOpts = append(clientOpts, func(op *s3.Options) {
			op.UsePathStyle = true
		})
	}
	client := s3.NewFromConfig(cfg, clientOpts...)
	return &S3Store{client: client, bucket: bucket}, nil
}

// Put writes data to key.
func (s *S3Store) Put(ctx context.Context, key string, data []byte, contentType string) error {
	in := &s3.PutObjectInput{
		Bucket:        &s.bucket,
		Key:           &key,
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
	}
	if contentType != "" {
		in.ContentType = &contentType
	}
	if _, err := s.client.PutObject(ctx, in); err != nil {
		return fmt.Errorf("s3 put %s: %w", key, err)
	}
	return nil
}

// Get returns the object stored at key, mapping not-found responses to
// ErrNotFound.
func (s *S3Store) Get(ctx context.Context, key string) ([]byte, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		if isS3NotFound(err) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("s3 get %s: %w", key, err)
	}
	defer func() { _ = out.Body.Close() }()
	b, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, fmt.Errorf("s3 read %s: %w", key, err)
	}
	return b, nil
}

// List returns all object keys under prefix, sorted.
func (s *S3Store) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	p := &s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: &prefix}
	for {
		out, err := s.client.ListObjectsV2(ctx, p)
		if err != nil {
			return nil, fmt.Errorf("s3 list %s: %w", prefix, err)
		}
		for _, obj := range out.Contents {
			if obj.Key != nil {
				keys = append(keys, *obj.Key)
			}
		}
		if out.IsTruncated == nil || !*out.IsTruncated || out.NextContinuationToken == nil {
			break
		}
		p.ContinuationToken = out.NextContinuationToken
	}
	sort.Strings(keys)
	return keys, nil
}

// Delete removes key; deleting a missing key is not an error (mirrors GCSStore).
func (s *S3Store) Delete(ctx context.Context, key string) error {
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil && !isS3NotFound(err) {
		return fmt.Errorf("s3 delete %s: %w", key, err)
	}
	return nil
}

// Compose concatenates srcKeys into dstKey client-side. S3 has no
// server-side multi-object compose, so the concatenated stream is streamed
// through a single PutObject with bounded memory — the same model as
// DirStore.Compose. Sources are RFC 1952 gzip members (see ComposeSession),
// whose concatenation is a valid gzip stream.
//
// SigV4 requires the payload SHA-256 up front and the concatenated stream is
// unseekable, so sources are read twice (they are immutable): pass one hashes
// them and totals their sizes, pass two streams them into the Put with the
// pre-computed hash attached to the context.
func (s *S3Store) Compose(ctx context.Context, dstKey string, srcKeys []string, contentType string) error {
	if len(srcKeys) == 0 {
		return nil
	}
	// Pass 1: hash the concatenation and total the size.
	hash := sha256.New()
	var total int64
	for _, k := range srcKeys {
		out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &k})
		if err != nil {
			if isS3NotFound(err) {
				return ErrNotFound
			}
			return fmt.Errorf("compose read %s: %w", k, err)
		}
		n, err := io.Copy(hash, out.Body)
		_ = out.Body.Close()
		if err != nil {
			return fmt.Errorf("compose read %s: %w", k, err)
		}
		total += n
	}

	// Pass 2: stream the sources again into a single Put. The Gets keep the
	// original ctx so they are signed with the normal (empty-payload) hash;
	// only the Put carries the pre-computed hash.
	var bodies []io.ReadCloser
	closeBodies := func() {
		for _, b := range bodies {
			_ = b.Close()
		}
	}
	defer closeBodies()
	for _, k := range srcKeys {
		out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &k})
		if err != nil {
			if isS3NotFound(err) {
				return ErrNotFound
			}
			return fmt.Errorf("compose read %s: %w", k, err)
		}
		bodies = append(bodies, out.Body)
	}
	in := &s3.PutObjectInput{
		Bucket:        &s.bucket,
		Key:           &dstKey,
		Body:          io.MultiReader(readerBodies(bodies)...),
		ContentLength: &total,
	}
	if contentType != "" {
		in.ContentType = &contentType
	}
	// The pre-computed payload hash (attached via the precomputedPayloadHash
	// middleware) keeps sigv4 from trying to (re)hash the unseekable body.
	putCtx := withPrecomputedPayloadHash(ctx, hex.EncodeToString(hash.Sum(nil)))
	if _, err := s.client.PutObject(putCtx, in); err != nil {
		return fmt.Errorf("s3 compose %s: %w", dstKey, err)
	}
	return nil
}

// readerBodies adapts the source bodies for io.MultiReader without closing
// them (Compose owns cleanup via defer).
func readerBodies(bodies []io.ReadCloser) []io.Reader {
	readers := make([]io.Reader, len(bodies))
	for i, b := range bodies {
		readers[i] = b
	}
	return readers
}

// precomputedHashKey carries a caller-computed SHA-256 hex digest to the
// precomputedPayloadHash middleware.
type precomputedHashKey struct{}

func withPrecomputedPayloadHash(ctx context.Context, sha256Hex string) context.Context {
	return context.WithValue(ctx, precomputedHashKey{}, sha256Hex)
}

// precomputedPayloadHash is a Finalize middleware that installs a
// caller-pre-computed payload SHA-256 into the request's stack values before
// sigv4's ComputePayloadSHA256 runs, so unseekable request bodies (Compose's
// concatenated stream) are not hashed/rewound by the signer. It is a no-op
// when no hash was attached or one is already set.
type precomputedPayloadHash struct{}

func (precomputedPayloadHash) ID() string { return "PrecomputedPayloadHash" }

func (precomputedPayloadHash) HandleFinalize(ctx context.Context, in smithymw.FinalizeInput, next smithymw.FinalizeHandler) (smithymw.FinalizeOutput, smithymw.Metadata, error) {
	if h, ok := ctx.Value(precomputedHashKey{}).(string); ok && h != "" && signer.GetPayloadHash(ctx) == "" {
		ctx = signer.SetPayloadHash(ctx, h)
	}
	return next.HandleFinalize(ctx, in)
}

func (precomputedPayloadHash) HandleSerialize(smithymw.SerializeInput, smithymw.SerializeHandler) (smithymw.SerializeOutput, smithymw.Metadata, error) {
	panic("precomputedPayloadHash: serialize not implemented")
}

func (precomputedPayloadHash) HandleDeserialize(smithymw.DeserializeInput, smithymw.DeserializeHandler) (smithymw.DeserializeOutput, smithymw.Metadata, error) {
	panic("precomputedPayloadHash: deserialize not implemented")
}

// isS3NotFound reports whether err is an object-level S3 not-found response
// (modeled NoSuchKey/NotFound errors or any 404 status), mirroring GCSStore's
// storage.ErrObjectNotExist mapping. Bucket-level failures (NoSuchBucket,
// e.g. a misnamed --s3-bucket) are deliberately excluded: they must stay
// loud configuration errors, not be mapped to a silently missing session.
func isS3NotFound(err error) bool {
	if err == nil {
		return false
	}
	var noSuchBucket *types.NoSuchBucket
	if errors.As(err, &noSuchBucket) {
		return false // bucket-level failure, not a missing object
	}
	var noSuchKey *types.NoSuchKey
	if errors.As(err, &noSuchKey) {
		return true
	}
	var notFound *types.NotFound
	if errors.As(err, &notFound) {
		return true
	}
	var respErr *httpresp.ResponseError
	if errors.As(err, &respErr) && respErr.Response != nil && respErr.Response.StatusCode == 404 {
		return true
	}
	return false
}
