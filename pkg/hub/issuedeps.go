package hub

import (
	"regexp"
	"strconv"
	"strings"
)

// ---------- Issue dependency parsing ("Depends on" / "Blocked by") ----------

// issueDepFenceRegex matches fenced code blocks (``` or ~~~, any length) so
// dependency mentions written inside code examples are ignored. Same
// semantics as stripFencedCodeBlocks in ui/static/board.js.
var issueDepFenceRegex = regexp.MustCompile("(?m)^[ \t]*(`{3,}|~{3,})[^\n]*\r?\n[\\s\\S]*?^[ \t]*(`{3,}|~{3,})[ \t]*$")

// issueDepLineRegex finds a "Depends on" / "Blocked by" marker
// (case-insensitive, optional colon) and captures the rest of the line,
// where the #N references live. Any list-bullet prefix ("- Depends on…",
// "* Blocked by:…") is naturally included: the marker is matched anywhere
// on the line, mirroring the (?i)\b(Closes|Fixes|Resolves)\s+#([0-9]+)
// precedent in bodyIssueRegex.
var issueDepLineRegex = regexp.MustCompile(`(?im)\b(?:depends[ \t]+on|blocked[ \t]+by)\s*:?\s*(.*)$`)

// issueDepRefRegex extracts a #N reference from a dependency line together
// with the non-whitespace token glued in front of the "#". When that token
// carries a "/" it is an owner/repo#N cross-repo reference — out of scope
// (same-repo only) and ignored.
var issueDepRefRegex = regexp.MustCompile(`(\S*)#([0-9]+)`)

// parseIssueDependencies extracts the same-repo issue numbers a body
// declares as dependencies: "Depends on #N" / "Blocked by #N" (case-
// insensitive, optional colon, comma/and-separated lists, optional
// list-bullet prefix). Fenced code blocks are stripped first, and
// cross-repo references (a "/" immediately before "#", e.g. owner/repo#N)
// are ignored. Results are deduped with order preserved; a body without
// dependencies yields nil.
func parseIssueDependencies(body string) []int {
	if strings.TrimSpace(body) == "" {
		return nil
	}
	text := issueDepFenceRegex.ReplaceAllString(body, "\n")
	var deps []int
	seen := map[int]bool{}
	for _, m := range issueDepLineRegex.FindAllStringSubmatch(text, -1) {
		for _, ref := range issueDepRefRegex.FindAllStringSubmatch(m[1], -1) {
			if strings.ContainsRune(ref[1], '/') {
				continue // owner/repo#N — cross-repo, out of scope
			}
			n, err := strconv.Atoi(ref[2])
			if err != nil || n <= 0 || seen[n] {
				continue
			}
			seen[n] = true
			deps = append(deps, n)
		}
	}
	return deps
}
