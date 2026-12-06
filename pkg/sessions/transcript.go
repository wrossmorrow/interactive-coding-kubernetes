package sessions

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
)

// maxPartFetchConcurrency caps the number of concurrent Store.Get calls
// ReadRawJSONL issues while fetching a session's transcript parts, so the
// read path stays bounded-parallel (one List + N parallel GETs) instead of
// paying N sequential round-trips for part-heavy sessions.
const maxPartFetchConcurrency = 8

// ReadRawJSONL reconstructs the uncompressed JSONL byte stream for sessionID
// from Store. It prefers compacted.jsonl.gz when present and falls back to
// concatenating all ordered parts/part-*.jsonl.gz objects.
func ReadRawJSONL(ctx context.Context, store Store, sessionID string) ([]byte, error) {
	if store == nil {
		return nil, nil
	}
	if compacted, err := store.Get(ctx, CompactedKey(sessionID)); err == nil {
		return gunzipAll(compacted)
	} else if !errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("read compacted transcript for %s: %w", sessionID, err)
	}

	keys, err := store.List(ctx, PartsPrefix(sessionID))
	if err != nil {
		return nil, fmt.Errorf("list transcript parts for %s: %w", sessionID, err)
	}
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		if _, ok := ParsePartOffset(k); ok {
			parts = append(parts, k)
		}
	}
	sort.Strings(parts)
	return readPartsInOrder(ctx, store, parts)
}

// readPartsInOrder fetches and gunzips parts with bounded parallelism
// (maxPartFetchConcurrency in-flight Gets) and concatenates the decompressed
// content in sorted key order, preserving the sequential part-stream order.
func readPartsInOrder(ctx context.Context, store Store, parts []string) ([]byte, error) {
	raw := make([][]byte, len(parts))
	errs := make([]error, len(parts))
	sem := make(chan struct{}, maxPartFetchConcurrency)
	var wg sync.WaitGroup
	for i, k := range parts {
		wg.Add(1)
		go func(i int, k string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			gz, err := store.Get(ctx, k)
			if err != nil {
				errs[i] = fmt.Errorf("read part %s: %w", k, err)
				return
			}
			out, err := gunzipAll(gz)
			if err != nil {
				errs[i] = fmt.Errorf("gunzip part %s: %w", k, err)
				return
			}
			raw[i] = out
		}(i, k)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	var out bytes.Buffer
	for _, b := range raw {
		out.Write(b)
	}
	return out.Bytes(), nil
}

// ReadTranscript reconstructs the transcript for sessionID into the same
// message slice shape returned by pi's `get_messages` RPC command so session-ui
// can render archived/paused sessions with zero running daemons.
func ReadTranscript(ctx context.Context, store Store, sessionID string) ([]map[string]any, error) {
	raw, err := ReadRawJSONL(ctx, store, sessionID)
	if err != nil || len(raw) == 0 {
		return []map[string]any{}, err
	}
	return ParseMessagesFromJSONL(raw), nil
}

// ParseMessagesFromJSONL parses pi session JSONL records (either wrapped
// `{type:"message", message:{...}}` entries or bare `{role:"..."}` objects)
// into a flat list of displayable messages.
func ParseMessagesFromJSONL(raw []byte) []map[string]any {
	msgs := make([]map[string]any, 0)
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 64*1024), 64*1024*1024)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal(line, &rec); err != nil {
			continue
		}
		if t, ok := rec["type"].(string); ok {
			switch t {
			case "message":
				if m, ok := rec["message"].(map[string]any); ok {
					msgs = append(msgs, m)
				}
			case "compaction":
				msgs = append(msgs, map[string]any{
					"role":         "compactionSummary",
					"summary":      rec["summary"],
					"tokensBefore": rec["tokensBefore"],
					"timestamp":    rec["timestamp"],
				})
			case "branch_summary":
				msgs = append(msgs, map[string]any{
					"role":      "branchSummary",
					"summary":   rec["summary"],
					"timestamp": rec["timestamp"],
				})
			}
			continue
		}
		if _, hasRole := rec["role"].(string); hasRole {
			msgs = append(msgs, rec)
		}
	}
	return msgs
}

// RewriteSessionHeaderCWD rewrites the "cwd" field of a leading pi JSONL
// {"type":"session", ...} header line to newCWD so sessions forked or resumed
// across environments (e.g. an ARC runner's /home/runner/_work/... forked into
// a sandbox's /work/repo) open cleanly in `pi --session`.
func RewriteSessionHeaderCWD(raw []byte, newCWD string) []byte {
	if len(raw) == 0 || newCWD == "" {
		return raw
	}
	nl := bytes.IndexByte(raw, '\n')
	var firstLine, rest []byte
	if nl >= 0 {
		firstLine = raw[:nl]
		rest = raw[nl:] // includes leading '\n'
	} else {
		firstLine = raw
	}
	trimmed := bytes.TrimSpace(firstLine)
	if len(trimmed) == 0 {
		return raw
	}
	var hdr map[string]any
	if err := json.Unmarshal(trimmed, &hdr); err != nil {
		return raw
	}
	if t, _ := hdr["type"].(string); t != "session" {
		return raw
	}
	if cur, _ := hdr["cwd"].(string); cur == newCWD {
		return raw
	}
	hdr["cwd"] = newCWD
	updated, err := json.Marshal(hdr)
	if err != nil {
		return raw
	}
	out := make([]byte, 0, len(updated)+len(rest))
	out = append(out, updated...)
	out = append(out, rest...)
	return out
}

// GunzipBytes decompresses gzip-compressed data with a hard output cap.
// b must be a valid RFC 1952 gzip stream; the decompressed output is rejected
// if it exceeds maxOut bytes, so a crafted small archive cannot exhaust memory.
func GunzipBytes(b []byte, maxOut int64) ([]byte, error) {
	if len(b) == 0 {
		return nil, nil
	}
	gr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	defer func() { _ = gr.Close() }()
	var out bytes.Buffer
	if _, err := io.Copy(&out, io.LimitReader(gr, maxOut+1)); err != nil {
		return nil, err
	}
	if int64(out.Len()) > maxOut {
		return nil, fmt.Errorf("decompressed payload exceeds %d-byte cap", maxOut)
	}
	return out.Bytes(), nil
}

func gunzipAll(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, nil
	}
	gr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer func() { _ = gr.Close() }()
	var out bytes.Buffer
	if _, err := io.Copy(&out, gr); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}
