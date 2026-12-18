package sessions

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestUnconfiguredStoreFailsLoud(t *testing.T) {
	t.Parallel()
	const reason = "role=ingestor has no object store configured"
	s := NewUnconfiguredStore(reason)
	ctx := context.Background()

	checks := []struct {
		name string
		err  error
	}{
		{"Put", s.Put(ctx, "k", []byte("v"), "text/plain")},
		{"Get", func() error { _, err := s.Get(ctx, "k"); return err }()},
		{"List", func() error { _, err := s.List(ctx, "p/"); return err }()},
		{"Delete", s.Delete(ctx, "k")},
		{"Compose", s.Compose(ctx, "dst", []string{"a"}, "application/gzip")},
	}
	for _, tc := range checks {
		t.Run(tc.name, func(t *testing.T) {
			if tc.err == nil {
				t.Fatalf("%s returned nil error, want failure", tc.name)
			}
			if errors.Is(tc.err, ErrNotFound) {
				t.Fatalf("%s returned ErrNotFound, want explicit unconfigured error", tc.name)
			}
			if !strings.Contains(tc.err.Error(), reason) {
				t.Fatalf("%s error = %q, want substring %q", tc.name, tc.err.Error(), reason)
			}
		})
	}
}

func TestUnconfiguredStoreDefaultReason(t *testing.T) {
	t.Parallel()
	s := NewUnconfiguredStore("")
	_, err := s.Get(context.Background(), "k")
	if err == nil || !strings.Contains(err.Error(), "object store is not configured") {
		t.Fatalf("err = %v, want default unconfigured message", err)
	}
}
