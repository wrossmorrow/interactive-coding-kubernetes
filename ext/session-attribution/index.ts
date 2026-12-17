/**
 * session-attribution: thin, model-agnostic pi extension that stamps session
 * and GitHub attribution headers onto every provider request routed through
 * Agent Router (Envoy AI Gateway).
 *
 * Headers stamped:
 *   - x-session-id   : session UUID (from SESSION_ID env or session filename)
 *   - x-session-name : human-readable session name (tracks /name renames live)
 *   - x-session-kind : actor kind ("interactive" | "analyst" | ...)
 *   - x-github-repo  : optional owner/repo
 *   - x-github-pr    : optional PR number
 */

import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

/**
 * Header-boundary sanitizer (mirrors sessions.SanitizeHTTPHeaderValue in
 * Go): drops control characters and anything outside printable ASCII
 * (0x20–0x7E), collapses whitespace runs to single spaces, trims, and
 * caps at 120 runes. Session names are free-form/Unicode for display; JS
 * fetch rejects header values containing codepoints > 0xFF (ByteString
 * TypeError), so anything stamped onto x-session-name must pass through
 * here first. Returns null when nothing printable-ASCII survives so the
 * caller can omit the header.
 */
function sanitizeHeaderValue(s: string | null | undefined): string | null {
  if (!s) return null;
  let out = "";
  for (const ch of s) {
    const code = ch.codePointAt(0)!;
    out += code >= 0x20 && code <= 0x7e ? ch : "";
  }
  out = out.replace(/\s+/g, " ").trim();
  const runes = Array.from(out);
  if (runes.length > 120) out = runes.slice(0, 120).join("").trimEnd();
  return out || null;
}

export default function (pi: ExtensionAPI) {
  let baseSessionId: string | null = process.env.SESSION_ID || null;

  function resolveSessionId(): string | null {
    if (!baseSessionId) return null;
    const parts = baseSessionId.split("_");
    return parts.length > 1 && parts[1] ? parts[1] : baseSessionId;
  }

  pi.on("session_start", async (_event, ctx) => {
    if (process.env.SESSION_ID) {
      baseSessionId = process.env.SESSION_ID;
      return;
    }
    const sessionFile = ctx.sessionManager.getSessionFile();
    if (sessionFile) {
      const match = sessionFile.match(/([^/\\]+)\.jsonl$/);
      if (match) {
        baseSessionId = match[1];
        return;
      }
    }
    baseSessionId = `ephemeral-${Date.now()}-${Math.random().toString(36).slice(2, 12)}`;
  });

  pi.on("before_provider_headers", (event, ctx) => {
    const sessionId = sanitizeHeaderValue(resolveSessionId() ?? ctx.sessionManager.getSessionId());
    if (sessionId) {
      event.headers["x-session-id"] = sessionId;
    }
    const name = sanitizeHeaderValue(pi.getSessionName() || process.env.SESSION_NAME);
    if (name) {
      event.headers["x-session-name"] = name;
    }
    // All env-derived attribution headers pass through the sanitizer: any of
    // them may carry free-text/codepoints > 0xFF (e.g. smart quotes pasted
    // into the repo field), which makes fetch throw ByteString TypeError on
    // every provider request.
    const kind = sanitizeHeaderValue(process.env.SESSION_KIND) || "interactive";
    event.headers["x-session-kind"] = kind;

    const repo = sanitizeHeaderValue(process.env.GITHUB_REPO);
    if (repo) {
      event.headers["x-github-repo"] = repo;
    }
    const pr = sanitizeHeaderValue(process.env.GITHUB_PR);
    if (pr) {
      event.headers["x-github-pr"] = pr;
    }
  });
}
