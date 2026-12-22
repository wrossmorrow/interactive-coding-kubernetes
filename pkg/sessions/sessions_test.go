package sessions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/workspace"
)

const testSessionID = "019dbbc7-1111-2222-3333-444455556666"

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSessionIDFromFileAndPartKey(t *testing.T) {
	if got := SessionIDFromFile("/home/node/.pi/agent/sessions/2026-05-06T12-00-00-000Z_" + testSessionID + ".jsonl"); got != testSessionID {
		t.Fatalf("SessionIDFromFile = %q, want %q", got, testSessionID)
	}
	if got := PartKey(testSessionID, 42); got != "sessions/"+testSessionID+"/parts/part-000000000042.jsonl.gz" {
		t.Fatalf("PartKey = %q", got)
	}
	if off, ok := ParsePartOffset(PartKey(testSessionID, 42)); !ok || off != 42 {
		t.Fatalf("ParsePartOffset = (%d, %v), want (42, true)", off, ok)
	}
}

func TestPauseResumeOffsetAndCloseCompose(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	workDir := t.TempDir()
	line1 := `{"type":"message","message":{"role":"user","content":[{"type":"text","text":"hello"}]}}` + "\n"
	path := writeFile(t, workDir, testSessionID+".jsonl", line1)

	u1 := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	ref := &Ref{
		SessionID: testSessionID,
		Path:      path,
		State:     map[string]any{"sessionName": "first-run"},
		Git:       workspace.GitState{Repo: "org/repo", Branch: "feat/a", HeadSHA: "abc123"},
	}

	// Flush part 0, then Pause (must NOT write _closed).
	st, err := u1.Flush(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if st.PartCount != 1 || st.LastOffset != int64(len(line1)) {
		t.Fatalf("after flush: %+v", st)
	}
	pst, err := u1.Pause(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if pst.Status != StatusPaused {
		t.Fatalf("after pause status = %q, want paused", pst.Status)
	}
	if _, err := store.Get(ctx, ClosedKey(testSessionID)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("pause must NOT write _closed, got err=%v", err)
	}

	// Simulate a new daemon process rejoining the same session.
	line2 := `{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"world"}]}}` + "\n"
	if err := os.WriteFile(path, []byte(line1+line2), 0o644); err != nil {
		t.Fatal(err)
	}
	u2 := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	hst, err := u2.Hydrate(ctx, testSessionID, path)
	if err != nil {
		t.Fatal(err)
	}
	if hst.LastOffset != int64(len(line1)) || hst.PartCount != 1 {
		t.Fatalf("hydrated state = %+v, want lastOffset=%d partCount=1", hst, len(line1))
	}
	if hst.Status != StatusActive {
		t.Fatalf("hydrate must resume a paused session to active, got %q", hst.Status)
	}

	fst, err := u2.Flush(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if fst.PartCount != 2 || fst.LastOffset != int64(len(line1)+len(line2)) {
		t.Fatalf("after resumed flush: %+v", fst)
	}
	// Verify both part-000000000000 and part-<len(line1)> exist intact.
	if _, err := store.Get(ctx, PartKey(testSessionID, 0)); err != nil {
		t.Fatalf("part 0 missing: %v", err)
	}
	if _, err := store.Get(ctx, PartKey(testSessionID, int64(len(line1)))); err != nil {
		t.Fatalf("resumed part missing: %v", err)
	}

	// Close writes _closed and composes compacted.jsonl.gz.
	cst, err := u2.CloseSession(ctx, ref, "closed")
	if err != nil {
		t.Fatal(err)
	}
	if cst.Status != StatusClosed || !u2.IsClosed(testSessionID) {
		t.Fatalf("expected closed state, got %+v", cst)
	}
	cb, err := store.Get(ctx, ClosedKey(testSessionID))
	if err != nil {
		t.Fatalf("_closed missing: %v", err)
	}
	var cr ClosedReport
	if err := json.Unmarshal(cb, &cr); err != nil || cr.Status != "ok" || cr.PartCount != 2 {
		t.Fatalf("unexpected _closed report: %+v (err=%v)", cr, err)
	}
	if _, err := store.Get(ctx, CompactedKey(testSessionID)); err != nil {
		t.Fatalf("compacted.jsonl.gz missing: %v", err)
	}

	// ReadTranscript from compacted.jsonl.gz returns both messages.
	msgs, err := ReadTranscript(ctx, store, testSessionID)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 || msgs[0]["role"] != "user" || msgs[1]["role"] != "assistant" {
		t.Fatalf("unexpected transcript messages: %+v", msgs)
	}
}

// TestFlushPreservesPausedStatus verifies that a Flush racing a Pause (the
// turn-end pre-flush of issue #629 takes u.mu right after the daemon Pause
// wrote status=paused) still ships new lines but must not clobber the paused
// status back to active in metadata.json.
func TestFlushPreservesPausedStatus(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	line1 := `{"type":"message","message":{"role":"user","content":[{"type":"text","text":"hello"}]}}` + "\n"
	line2 := `{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"world"}]}}` + "\n"
	path := writeFile(t, t.TempDir(), testSessionID+".jsonl", line1)

	u := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	ref := &Ref{SessionID: testSessionID, Path: path}
	if _, err := u.Flush(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if pst, err := u.Pause(ctx, ref); err != nil || pst.Status != StatusPaused {
		t.Fatalf("pause: state=%+v err=%v", pst, err)
	}

	// A new line arrives after the pause; a racing flush must ship it but
	// keep the session paused.
	if err := os.WriteFile(path, []byte(line1+line2), 0o644); err != nil {
		t.Fatal(err)
	}
	st, err := u.Flush(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if st.Status != StatusPaused {
		t.Fatalf("flush after pause: status = %q, want paused", st.Status)
	}
	if st.PartCount != 2 || st.LastOffset != int64(len(line1)+len(line2)) {
		t.Fatalf("paused flush must still ship new lines: %+v", st)
	}

	metaRaw, err := store.Get(ctx, MetadataKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta Metadata
	if err := json.Unmarshal(metaRaw, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Status != StatusPaused {
		t.Fatalf("stored metadata status = %q, want paused", meta.Status)
	}
}

func TestUploaderSplitsLargeParts(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	content := "{\"a\":1}\n{\"b\":22}\n{\"c\":333}\n"
	path := writeFile(t, t.TempDir(), testSessionID+".jsonl", content)
	u := NewUploader(store, time.Hour, 20, nil)
	st, err := u.Flush(ctx, &Ref{SessionID: testSessionID, Path: path})
	if err != nil {
		t.Fatal(err)
	}
	if st.PartCount != 2 || st.LastOffset != int64(len(content)) {
		t.Fatalf("got partCount=%d lastOffset=%d, want 2 and %d", st.PartCount, st.LastOffset, len(content))
	}
}

func TestRewriteSessionHeaderCWD(t *testing.T) {
	in := []byte("{\"type\":\"session\",\"version\":3,\"id\":\"abc\",\"cwd\":\"/home/runner/_work/repo/repo\"}\n{\"type\":\"message\",\"message\":{\"role\":\"user\"}}\n")
	out := RewriteSessionHeaderCWD(in, "/work/repo")
	lines := bytes.Split(bytes.TrimRight(out, "\n"), []byte("\n"))
	if len(lines) != 2 {
		t.Fatalf("expected 2 lines, got %d", len(lines))
	}
	var hdr map[string]any
	if err := json.Unmarshal(lines[0], &hdr); err != nil {
		t.Fatalf("unmarshal rewritten header: %v", err)
	}
	if hdr["cwd"] != "/work/repo" || hdr["id"] != "abc" {
		t.Fatalf("unexpected rewritten header: %+v", hdr)
	}
	if string(lines[1]) != `{"type":"message","message":{"role":"user"}}` {
		t.Fatalf("second line mutated: %s", lines[1])
	}
	// Non-session first line is returned unchanged.
	bare := []byte(`{"type":"message","message":{"role":"user"}}` + "\n")
	if !bytes.Equal(RewriteSessionHeaderCWD(bare, "/work/repo"), bare) {
		t.Fatal("non-session JSONL should not be modified")
	}
}

func TestUploaderRefreshesGitStateOnFlush(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	ctx := context.Background()

	run := func(t *testing.T, dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v: %s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}

	repoDir := t.TempDir()
	run(t, repoDir, "init", "-b", "feat/init")
	run(t, repoDir, "config", "user.name", "Test")
	run(t, repoDir, "config", "user.email", "test@example.com")
	if err := os.WriteFile(filepath.Join(repoDir, "seed.txt"), []byte("seed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run(t, repoDir, "add", ".")
	run(t, repoDir, "commit", "-m", "init")
	headSHA := run(t, repoDir, "rev-parse", "HEAD")

	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Seed metadata with intentionally stale branch/sha so the flush's live
	// re-read has something to override.
	staleMeta := Metadata{SessionID: testSessionID, SessionKind: KindInteractive, Status: StatusActive, Repo: "org/repo", Branch: "feat/stale", HeadSHA: "stale"}
	staleJSON, _ := json.Marshal(staleMeta)
	if err := store.Put(ctx, MetadataKey(testSessionID), staleJSON, JSONContentType); err != nil {
		t.Fatal(err)
	}

	u := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	u.SetWorkDir(repoDir)

	seedRef := &Ref{SessionID: testSessionID, Path: "", SessionKind: KindInteractive, Git: workspace.GitState{Repo: "org/repo", Branch: "feat/stale", HeadSHA: "stale"}}
	st, err := u.Flush(ctx, seedRef)
	if err != nil {
		t.Fatal(err)
	}
	if st.Metadata == nil {
		t.Fatal("missing metadata after flush")
	}
	// Live re-read must override the stale ref-carried state.
	if st.Metadata.Branch != "feat/init" {
		t.Fatalf("branch = %q, want %q", st.Metadata.Branch, "feat/init")
	}
	if st.Metadata.HeadSHA != headSHA {
		t.Fatalf("head sha = %q, want %q", st.Metadata.HeadSHA, headSHA)
	}
	if st.Metadata.Repo != "org/repo" {
		t.Fatalf("repo = %q, want %q", st.Metadata.Repo, "org/repo")
	}

	// A separate session whose kind is analyst must not refresh from git.
	an := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	an.SetWorkDir(repoDir)
	anRef := &Ref{SessionID: "analyst-sess", Path: "", SessionKind: KindAnalyst, Git: workspace.GitState{Repo: "org/repo", Branch: "feat/stale", HeadSHA: "stale"}}
	ast, err := an.Flush(ctx, anRef)
	if err != nil {
		t.Fatal(err)
	}
	if ast.Metadata == nil {
		t.Fatal("missing analyst metadata after flush")
	}
	if ast.Metadata.Branch != "feat/stale" || ast.Metadata.HeadSHA != "stale" {
		t.Fatalf("analyst metadata refreshed from git: %+v", ast.Metadata)
	}

	// Detached HEAD: branch is ignored (previous branch retained), sha updates.
	run(t, repoDir, "checkout", "--detach", "HEAD")
	detachedSHA := run(t, repoDir, "rev-parse", "HEAD")
	st2, err := u.Flush(ctx, &Ref{SessionID: testSessionID, Path: "", SessionKind: KindInteractive})
	if err != nil {
		t.Fatal(err)
	}
	if st2.Metadata.Branch != "feat/init" {
		t.Fatalf("detached head branch = %q, want retained %q", st2.Metadata.Branch, "feat/init")
	}
	if st2.Metadata.HeadSHA != detachedSHA {
		t.Fatalf("detached head sha = %q, want %q", st2.Metadata.HeadSHA, detachedSHA)
	}
}

func TestModelConfigFromStateThinkingLevel(t *testing.T) {
	mc := ModelConfigFromState(map[string]any{
		"model":         map[string]any{"provider": "gateway", "modelId": "model-alpha"},
		"thinkingLevel": "high",
	})
	if got := mc["thinkingLevel"]; got != "high" {
		t.Fatalf("thinkingLevel = %v, want high", got)
	}
	if mc["modelId"] != "model-alpha" {
		t.Fatalf("modelId = %v, want model-alpha", mc["modelId"])
	}

	// Missing/empty/non-string levels are omitted so a flush never clobbers
	// a hub-written thinkingLevel with a zero value.
	for _, state := range []map[string]any{
		nil,
		{"thinkingLevel": ""},
		{"thinkingLevel": 3},
	} {
		if mc := ModelConfigFromState(state); mc["thinkingLevel"] != nil {
			t.Fatalf("state %v produced thinkingLevel %v, want absent", state, mc["thinkingLevel"])
		}
	}
}

// TestResumeRebaseShortenedPrefixAfterCompaction pins the root-cause fix for
// the stale resumed-turn transcript (issue #823): when a resumed daemon
// rehydrates the session file with a cwd rewrite that SHORTENS the prefix,
// the resumed run's parts start at byte offsets below the stored
// compacted.jsonl.gz length and ReadRawJSONL's shadow filter drops them, so
// ReadTranscript legitimately missed the post-resume turns. RebaseResumedPrefix
// (invoked from the resume path when the rewrite changed the length) replaces
// the compacted base with the rehydrated prefix, so the new turns are always
// fetched. The no-compaction variant pins that a store without a compacted
// base has no offset collision: the rebase must be a no-op and the transcript
// must stay fresh regardless. The compacted-tail variant pins that parts
// whose offset lands at/above the shortened rebased base length are deleted
// by the rebase — their bytes are already inside the rebased base, and
// ReadRawJSONL would otherwise re-append them (duplicating lines) — and that
// the final close still preserves them, because ComposeSession folds the
// rebased base as its first compose source instead of recomposing the parts
// alone (which would strand the tail bytes the deleted parts carried).
func TestResumeRebaseShortenedPrefixAfterCompaction(t *testing.T) {
	const (
		longCWD  = "/home/runner/_work/interactive-coding-kubernetes/interactive-coding-kubernetes"
		newCWD   = "/work/repo"
		turn1Msg = "turn one done"
		turn2Msg = "turn two done"
	)
	messageLine := func(text string) string {
		return `{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"` + text + `"}]}}` + "\n"
	}
	latestAssistant := func(t *testing.T, msgs []map[string]any) string {
		t.Helper()
		for i := len(msgs) - 1; i >= 0; i-- {
			if role, _ := msgs[i]["role"].(string); role != "assistant" {
				continue
			}
			blocks, _ := msgs[i]["content"].([]any)
			var out string
			for _, b := range blocks {
				if bm, ok := b.(map[string]any); ok {
					if txt, _ := bm["text"].(string); txt != "" {
						out = txt
					}
				}
			}
			if out != "" {
				return out
			}
		}
		return ""
	}

	const tailLine = `{"type":"note","n":1}` + "\n"
	for _, mode := range []string{"no-compaction", "compacted", "compacted-tail"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			store, err := NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			initial := `{"type":"session","id":"` + testSessionID + `","cwd":"` + longCWD + `"}` + "\n" + messageLine(turn1Msg)
			path := writeFile(t, dir, testSessionID+".jsonl", initial)

			// First run: flush turn 1, then optionally compact (the close /
			// archive paths write compacted.jsonl.gz).
			u1 := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
			ref := &Ref{SessionID: testSessionID, Path: path}
			if _, err := u1.Flush(ctx, ref); err != nil {
				t.Fatal(err)
			}
			if mode != "no-compaction" {
				if err := ComposeSession(ctx, store, testSessionID); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "compacted-tail" {
				// A small trailing part beyond the compacted base whose length
				// is smaller than the header delta below: after the rebase its
				// offset lands at/above the new base length and ReadRawJSONL
				// would append it a second time unless the rebase deletes it.
				if err := os.WriteFile(path, []byte(initial+tailLine), 0o600); err != nil {
					t.Fatal(err)
				}
				if _, err := u1.Flush(ctx, ref); err != nil {
					t.Fatal(err)
				}
			}

			// Rejoining daemon: rehydrate the local file with a cwd rewrite
			// that shortens the prefix (mirrors cmd/pi-sessiond's resume).
			raw, err := ReadRawJSONL(ctx, store, testSessionID)
			if err != nil {
				t.Fatal(err)
			}
			rewritten := RewriteSessionHeaderCWD(raw, newCWD)
			if len(rewritten) >= len(raw) {
				t.Fatalf("fixture must shorten the prefix: raw=%d rewritten=%d", len(raw), len(rewritten))
			}
			if err := os.WriteFile(path, rewritten, 0o600); err != nil {
				t.Fatal(err)
			}
			u2 := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
			if _, err := u2.Hydrate(ctx, testSessionID, path); err != nil {
				t.Fatal(err)
			}
			u2.AdjustOffset(testSessionID, int64(len(rewritten)))
			if err := u2.RebaseResumedPrefix(ctx, testSessionID); err != nil {
				t.Fatal(err)
			}
			if mode == "no-compaction" {
				// No compacted base existed: the rebase must not invent one.
				if _, err := store.Get(ctx, CompactedKey(testSessionID)); !errors.Is(err, ErrNotFound) {
					t.Fatalf("rebase without a compacted base must be a no-op, get err = %v", err)
				}
			}
			if mode == "compacted-tail" {
				// The trailing part's offset is at/above the rebased base length
				// and its bytes are already inside the rehydrated prefix: the
				// rebase must have deleted it.
				keys, err := store.List(ctx, PartsPrefix(testSessionID))
				if err != nil {
					t.Fatal(err)
				}
				for _, k := range keys {
					if off, ok := ParsePartOffset(k); ok && off >= int64(len(rewritten)) {
						t.Fatalf("rebase left surviving part %s at offset %d >= rebased base length %d", k, off, len(rewritten))
					}
				}
			}

			// pi appends turn 2 on the resumed run; the daemon flushes it.
			if err := os.WriteFile(path, append(append([]byte{}, rewritten...), []byte(messageLine(turn2Msg))...), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := u2.Flush(ctx, ref); err != nil {
				t.Fatal(err)
			}

			msgs, err := ReadTranscript(ctx, store, testSessionID)
			if err != nil {
				t.Fatal(err)
			}
			if got := latestAssistant(t, msgs); got != turn2Msg {
				t.Fatalf("latest assistant text = %q, want the post-resume turn %q (transcript stale)", got, turn2Msg)
			}
			if mode == "compacted-tail" {
				// The tail line must appear exactly once in the reconstructed
				// stream: no duplicate from the pre-rebase surviving part.
				rawStream, err := ReadRawJSONL(ctx, store, testSessionID)
				if err != nil {
					t.Fatal(err)
				}
				if n := bytes.Count(rawStream, []byte(tailLine)); n != 1 {
					t.Fatalf("tail line appears %d times in the reconstructed stream, want exactly 1", n)
				}
			}

			// Final close: ComposeSession must fold the (rebased) compacted
			// base as the first compose source, not re-compose the surviving
			// parts alone — after the rebase deleted the at/above-base part,
			// the tail line lived ONLY inside compacted.jsonl.gz, and a
			// parts-only recompose would drop it permanently.
			if _, err := u2.CloseSession(ctx, ref, "closed"); err != nil {
				t.Fatal(err)
			}
			rawStream, err := ReadRawJSONL(ctx, store, testSessionID)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "compacted-tail" {
				if n := bytes.Count(rawStream, []byte(tailLine)); n != 1 {
					t.Fatalf("after close, tail line appears %d times in the compacted stream, want exactly 1", n)
				}
			}
			if mode != "no-compaction" && bytes.Contains(rawStream, []byte(longCWD)) {
				// With a compacted base present the rebased (rewritten-header)
				// base is folded first and the shadowed part@0 is excluded, so
				// the stale pre-rewrite header must not resurrect.
				t.Fatal("after close, the compacted stream resurrected the stale pre-rewrite header (old cwd)")
			}
			msgs, err = ReadTranscript(ctx, store, testSessionID)
			if err != nil {
				t.Fatal(err)
			}
			if got := latestAssistant(t, msgs); got != turn2Msg {
				t.Fatalf("after close, latest assistant text = %q, want the post-resume turn %q", got, turn2Msg)
			}
		})
	}
}

// TestComposeSessionBaseAwareFoldsTailAndIsIdempotent pins the compose design
// behind the #823 rebase fix: ComposeSession folds an existing compacted base
// as the first compose source and includes only parts at/above the base's
// decompressed length, so (a) shadowed parts (e.g. the stale pre-rewrite
// header kept in part@0) are never re-emitted, (b) at/above-base tail bytes
// that were already folded into a rebased base are not duplicated, and
// (c) repeated composes are no-ops instead of growing the stream.
func TestComposeSessionBaseAwareFoldsTailAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	header := `{"type":"session","id":"` + testSessionID + `","cwd":"/work/repo"}` + "\n"
	tailLine := `{"type":"note","n":1}` + "\n"

	// Simulate the post-rebase store state: compacted.jsonl.gz holds the full
	// rehydrated prefix (header + tail line); the tail part was already
	// consumed into the base; a stale shadowed part@0 with the old bytes is
	// still present.
	if err := store.Put(ctx, CompactedKey(testSessionID), mustGz(t, header+tailLine), PartContentType); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, PartKey(testSessionID, 0), mustGz(t, `{"type":"session","stale":true}`+"\n"), PartContentType); err != nil {
		t.Fatal(err)
	}

	if err := ComposeSession(ctx, store, testSessionID); err != nil {
		t.Fatal(err)
	}
	raw, err := ReadRawJSONL(ctx, store, testSessionID)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != header+tailLine {
		t.Fatalf("composed stream = %q, want exactly %q", raw, header+tailLine)
	}

	// A re-compose after the base already covers the shadowed part must be a
	// no-op (idempotent), not a re-emission or growth.
	if err := ComposeSession(ctx, store, testSessionID); err != nil {
		t.Fatal(err)
	}
	raw2, err := ReadRawJSONL(ctx, store, testSessionID)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, raw2) {
		t.Fatalf("re-compose changed the stream:\nfirst = %q\nsecond = %q", raw, raw2)
	}

	// A post-resume part appended above the base must fold in behind the base
	// (never replace it): compose base + new tail part.
	newLine := `{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"after"}]}}` + "\n"
	if err := store.Put(ctx, PartKey(testSessionID, int64(len(header+tailLine))), mustGz(t, newLine), PartContentType); err != nil {
		t.Fatal(err)
	}
	if err := ComposeSession(ctx, store, testSessionID); err != nil {
		t.Fatal(err)
	}
	raw3, err := ReadRawJSONL(ctx, store, testSessionID)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw3) != header+tailLine+newLine {
		t.Fatalf("composed stream = %q, want %q", raw3, header+tailLine+newLine)
	}
}

func mustGz(t *testing.T, s string) []byte {
	t.Helper()
	b, err := GzipBytes([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// rebasingTestStore wraps a DirStore and records the atomic RebaseBase calls
// an HTTPStore-style store would make against the hub. The hub exposes no
// DELETE route for objects, so stores that cannot succeed at per-part Delete
// must delegate the base swap + shadowed-tail deletion to one atomic
// Rebaser.RebaseBase call instead.
type rebasingTestStore struct {
	Store
	rebaseCalls int
	lastKey     string
	lastBase    []byte
	rebaseErr   error
	deletes     int
}

func (s *rebasingTestStore) RebaseBase(_ context.Context, key string, gzippedBase []byte) error {
	s.rebaseCalls++
	s.lastKey = key
	s.lastBase = append([]byte(nil), gzippedBase...)
	return s.rebaseErr
}

func (s *rebasingTestStore) Delete(ctx context.Context, key string) error {
	s.deletes++
	return s.Store.Delete(ctx, key)
}

// listFailStore fails every List call (hub 5xx / timeout / EOF stand-in).
type listFailStore struct{ Store }

func (s listFailStore) List(context.Context, string) ([]string, error) {
	return nil, errors.New("hub list unavailable")
}

// TestRebaseResumedPrefixUsesAtomicRebaser pins the real-deployment path of
// the #823 rebase fix: when the store implements Rebaser (HTTPStore does —
// the hub has no object DELETE route, so a Put-then-per-part-Delete sequence
// would leave every shadowed part in place and duplicate its lines), the
// rebase must delegate to a single atomic RebaseBase call carrying the new
// compacted base, must not attempt per-part Deletes, and must propagate
// rebase errors to the caller (which logs and fails open).
func TestRebaseResumedPrefixUsesAtomicRebaser(t *testing.T) {
	const (
		longCWD  = "/home/runner/_work/interactive-coding-kubernetes/interactive-coding-kubernetes"
		newCWD   = "/work/repo"
		turn1Msg = "turn one done"
	)
	messageLine := `{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"` + turn1Msg + `"}]}}` + "\n"
	tailLine := `{"type":"note","n":1}` + "\n"
	ctx := context.Background()

	dir, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rec := &rebasingTestStore{Store: dir}
	dir_ := t.TempDir()
	initial := `{"type":"session","id":"` + testSessionID + `","cwd":"` + longCWD + `"}` + "\n" + messageLine
	path := writeFile(t, dir_, testSessionID+".jsonl", initial)

	// First run: flush turn 1, compact, then ship a small trailing part
	// (the at/above-base shadowed tail of the compacted-tail fixture).
	u1 := NewUploader(dir, time.Hour, DefaultMaxPartBytes, nil)
	ref := &Ref{SessionID: testSessionID, Path: path}
	if _, err := u1.Flush(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if err := ComposeSession(ctx, dir, testSessionID); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(initial+tailLine), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := u1.Flush(ctx, ref); err != nil {
		t.Fatal(err)
	}

	// Rejoining daemon: rehydrate with a shortening cwd rewrite, then rebase
	// through the Rebaser-capable store.
	raw, err := ReadRawJSONL(ctx, dir, testSessionID)
	if err != nil {
		t.Fatal(err)
	}
	rewritten := RewriteSessionHeaderCWD(raw, newCWD)
	if len(rewritten) >= len(raw) {
		t.Fatalf("fixture must shorten the prefix: raw=%d rewritten=%d", len(raw), len(rewritten))
	}
	if err := os.WriteFile(path, rewritten, 0o600); err != nil {
		t.Fatal(err)
	}
	u2 := NewUploader(rec, time.Hour, DefaultMaxPartBytes, nil)
	if _, err := u2.Hydrate(ctx, testSessionID, path); err != nil {
		t.Fatal(err)
	}
	u2.AdjustOffset(testSessionID, int64(len(rewritten)))
	if err := u2.RebaseResumedPrefix(ctx, testSessionID); err != nil {
		t.Fatal(err)
	}
	if rec.rebaseCalls != 1 {
		t.Fatalf("RebaseBase calls = %d, want 1", rec.rebaseCalls)
	}
	if rec.deletes != 0 {
		t.Fatalf("per-part Delete attempts = %d, want 0 (the rebase must delegate to the atomic RebaseBase path)", rec.deletes)
	}
	if rec.lastKey != CompactedKey(testSessionID) {
		t.Fatalf("RebaseBase key = %q, want %q", rec.lastKey, CompactedKey(testSessionID))
	}
	gotBase, err := GunzipBytes(rec.lastBase, 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotBase) != string(rewritten) {
		t.Fatalf("RebaseBase carried base %q, want the rehydrated prefix %q", gotBase, rewritten)
	}
	// The fallback sequence must NOT have run: the compacted base in the
	// underlying store is untouched (only the atomic call carries it).
	storedBase, err := dir.Get(ctx, CompactedKey(testSessionID))
	if err != nil {
		t.Fatalf("read stored compacted base: %v", err)
	}
	if string(storedBase) == string(rec.lastBase) {
		t.Fatal("fallback Put wrote the compacted base directly; the Rebaser path must delegate only")
	}

	// Rebase errors must surface to the caller (which logs and fails open).
	boom := errors.New("rebase rejected")
	rec.rebaseErr = boom
	if err := u2.RebaseResumedPrefix(ctx, testSessionID); !errors.Is(err, boom) {
		t.Fatalf("RebaseResumedPrefix err = %v, want %v", err, boom)
	}
}

// TestRebaseResumedPrefixListFailureFailsOpen pins that a failing List in the
// fallback (non-Rebaser) path is logged and the resume still fails open: the
// base swap still lands and the function returns nil, rather than skipping
// the cleanup silently with no signal at all.
func TestRebaseResumedPrefixListFailureFailsOpen(t *testing.T) {
	const (
		longCWD = "/home/runner/_work/interactive-coding-kubernetes/interactive-coding-kubernetes"
		newCWD  = "/work/repo"
	)
	messageLine := `{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"turn one"}]}}` + "\n"
	ctx := context.Background()

	dir, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir_ := t.TempDir()
	initial := `{"type":"session","id":"` + testSessionID + `","cwd":"` + longCWD + `"}` + "\n" + messageLine
	path := writeFile(t, dir_, testSessionID+".jsonl", initial)

	u1 := NewUploader(dir, time.Hour, DefaultMaxPartBytes, nil)
	ref := &Ref{SessionID: testSessionID, Path: path}
	if _, err := u1.Flush(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if err := ComposeSession(ctx, dir, testSessionID); err != nil {
		t.Fatal(err)
	}
	raw, err := ReadRawJSONL(ctx, dir, testSessionID)
	if err != nil {
		t.Fatal(err)
	}
	rewritten := RewriteSessionHeaderCWD(raw, newCWD)
	if len(rewritten) >= len(raw) {
		t.Fatalf("fixture must shorten the prefix: raw=%d rewritten=%d", len(raw), len(rewritten))
	}
	if err := os.WriteFile(path, rewritten, 0o600); err != nil {
		t.Fatal(err)
	}
	u2 := NewUploader(dir, time.Hour, DefaultMaxPartBytes, nil)
	if _, err := u2.Hydrate(ctx, testSessionID, path); err != nil {
		t.Fatal(err)
	}
	u2.AdjustOffset(testSessionID, int64(len(rewritten)))
	// Swap in a store whose List fails (stand-in for a hub 5xx / timeout).
	u2.store = listFailStore{Store: dir}
	if err := u2.RebaseResumedPrefix(ctx, testSessionID); err != nil {
		t.Fatalf("rebase with failing List must fail open, got err = %v", err)
	}
	// The base swap must still have landed despite the failed cleanup.
	gz, err := dir.Get(ctx, CompactedKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	gotBase, err := GunzipBytes(gz, 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotBase) != string(rewritten) {
		t.Fatalf("compacted base = %q, want the rehydrated prefix %q", gotBase, rewritten)
	}
}

// TestComposeSessionCorruptBaseFallsBackToParts pins the availability guard on
// the terminal archive path: a corrupt compacted.jsonl.gz base (reachable via
// PUT before gzip validation existed) must not wedge close/finalize. When
// gunzipAll on an existing base fails, ComposeSession logs and degrades to a
// parts-only compose (no base in the sources, baseLen=0 so no part is
// skipped) instead of hard-failing, letting the terminal metadata commit.
func TestComposeSessionCorruptBaseFallsBackToParts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	line := `{"type":"note","n":1}` + "\n"
	if err := store.Put(ctx, CompactedKey(testSessionID), []byte("not gzip at all"), PartContentType); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, PartKey(testSessionID, 0), GzipBytesOrDie(t, line), PartContentType); err != nil {
		t.Fatal(err)
	}
	if err := ComposeSession(ctx, store, testSessionID); err != nil {
		t.Fatalf("ComposeSession with a corrupt base: %v", err)
	}
	got, err := store.Get(ctx, CompactedKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	base, err := GunzipBytes(got, 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	if string(base) != line {
		t.Fatalf("recomposed base = %q, want the parts-only fold %q", base, line)
	}
}

// GzipBytesOrDie is a test helper wrapping GzipBytes.
func GzipBytesOrDie(t *testing.T, s string) []byte {
	t.Helper()
	b, err := GzipBytes([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestRebaseResumedPrefixEmptyLocalFileNoop pins the destructive-edge-case
// guard on the daemon side: a zero-byte local session file must satisfy
// neither the rebase path nor any store mutation. Without the len(data)==0
// guard it would satisfy "shorter than the base" and rebase the canonical
// stream to an empty prefix, stranding every part's bytes.
func TestRebaseResumedPrefixEmptyLocalFileNoop(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, CompactedKey(testSessionID), GzipBytesOrDie(t, "hello\n"), PartContentType); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, PartKey(testSessionID, 6), GzipBytesOrDie(t, "tail\n"), PartContentType); err != nil {
		t.Fatal(err)
	}
	path := writeFile(t, t.TempDir(), testSessionID+".jsonl", "")
	u := NewUploader(store, time.Hour, DefaultMaxPartBytes, nil)
	if _, err := u.Hydrate(ctx, testSessionID, path); err != nil {
		t.Fatal(err)
	}
	if err := u.RebaseResumedPrefix(ctx, testSessionID); err != nil {
		t.Fatal(err)
	}
	// The base and the at/above-base part are both untouched.
	got, err := store.Get(ctx, CompactedKey(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	if base, _ := GunzipBytes(got, 16<<20); string(base) != "hello\n" {
		t.Fatalf("base after empty-file rebase = %q, want the original", base)
	}
	keys, err := store.List(ctx, PartsPrefix(testSessionID))
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 {
		t.Fatalf("parts after empty-file rebase = %v, want the original part intact", keys)
	}
}
