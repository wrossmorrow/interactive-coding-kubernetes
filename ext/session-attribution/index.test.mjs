// Unit tests for the session-attribution extension header sanitization.
// Run via `just test-ext` (node --test with type stripping for index.ts).
import test from "node:test";
import assert from "node:assert/strict";

const { default: sessionAttribution } = await import("./index.ts");

const ENV_KEYS = ["SESSION_ID", "SESSION_NAME", "SESSION_KIND", "GITHUB_REPO", "GITHUB_PR"];
const ATTRIB_HEADERS = ["x-session-id", "x-session-name", "x-session-kind", "x-github-repo", "x-github-pr"];

// Runs the extension through session_start + before_provider_headers with the
// given env (other SESSION_*/GITHUB_* vars cleared), returning the stamped
// headers.
async function stampHeaders(env, { sessionName = null } = {}) {
  const saved = {};
  for (const key of ENV_KEYS) {
    saved[key] = process.env[key];
    delete process.env[key];
  }
  Object.assign(process.env, env);
  try {
    const handlers = {};
    const pi = {
      on: (event, handler) => {
        handlers[event] = handler;
      },
      getSessionName: () => sessionName,
    };
    const ctx = {
      sessionManager: {
        getSessionId: () => "ctx-session-id",
        getSessionFile: () => null,
      },
    };
    sessionAttribution(pi);
    await handlers.session_start({}, ctx);
    const event = { headers: {} };
    await handlers.before_provider_headers(event, ctx);
    return event.headers;
  } finally {
    for (const key of ENV_KEYS) {
      if (saved[key] === undefined) delete process.env[key];
      else process.env[key] = saved[key];
    }
  }
}

test("clean attribution env values pass through unchanged", async () => {
  const headers = await stampHeaders(
    {
      SESSION_ID: "abc123_deadbeef-0000-1111-2222-333344445555",
      SESSION_KIND: "analyst",
      GITHUB_REPO: "wrossmorrow/interactive-coding-kubernetes",
      GITHUB_PR: "548",
    },
    { sessionName: "fix the bug" },
  );
  assert.equal(headers["x-session-id"], "deadbeef-0000-1111-2222-333344445555");
  assert.equal(headers["x-session-name"], "fix the bug");
  assert.equal(headers["x-session-kind"], "analyst");
  assert.equal(headers["x-github-repo"], "wrossmorrow/interactive-coding-kubernetes");
  assert.equal(headers["x-github-pr"], "548");
});

test("x-session-kind defaults to interactive when unset or unsanitizable", async () => {
  const unset = await stampHeaders({});
  assert.equal(unset["x-session-kind"], "interactive");

  const mangled = await stampHeaders({ SESSION_KIND: "\u00e9\u201c\u2026" });
  assert.equal(mangled["x-session-kind"], "interactive");
});

test("non-Latin-1 codepoints in env-derived headers are sanitized, not stamped raw", async () => {
  const headers = await stampHeaders({
    SESSION_ID: "abc123_sess-1",
    SESSION_KIND: "analy\u2019st",
    GITHUB_REPO: "owner/repo\u201cname\u201d \u2014 sub\u2026",
    GITHUB_PR: "548\ud83c\udf89",
  });
  assert.equal(headers["x-session-kind"], "analyst");
  assert.equal(headers["x-github-repo"], "owner/reponame sub");
  assert.equal(headers["x-github-pr"], "548");
  for (const key of ATTRIB_HEADERS) {
    const value = headers[key];
    if (value === undefined) continue;
    // Every stamped value must be ByteString-safe (no codepoints > 0xFF) and
    // printable ASCII; Headers construction throws otherwise (this mirrors the
    // undici TypeError the PR fixes).
    for (const ch of value) assert.ok(ch.codePointAt(0) <= 0xff, `codepoint in ${key}: ${value}`);
    new Headers({ [key]: value });
  }
});

test("env-derived headers that sanitize to empty are omitted", async () => {
  const headers = await stampHeaders({
    SESSION_ID: "abc123_sess-1",
    GITHUB_REPO: "\u201c\u2026\u201d",
    GITHUB_PR: "\ud83c\udf89",
  });
  assert.equal("x-github-repo" in headers, false);
  assert.equal("x-github-pr" in headers, false);
});