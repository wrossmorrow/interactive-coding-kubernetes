// ---------------------------------------------------------------- #settings view (issue #871, Phase 2 PR 2.1)
// Profile & Display for every signed-in user (personal prefs live in
// localStorage only — zero backend) plus the admin-only Users table backed
// by the /api/admin/users API (rendered only when /api/me reports role
// "admin"). The API never returns tokens/secrets.
"use strict";

// Render sequence guard: applyView may re-enter renderSettings; a fetch
// that settles after a newer render started must not clobber it.
let settingsRenderSeq = 0;

function settingsFetchMe() {
  // Fail-open like loadAuthInfo: an unreachable /api/me just renders empty
  // profile fields instead of blocking the view.
  return fetch("/api/me")
    .then((r) => (r.ok ? r.json().catch(() => ({})) : {}))
    .then((j) => j || {})
    .catch(() => ({}));
}

function settingsRow(grid, label, value) {
  grid.append(el("div", "settings-k", label), el("div", "settings-v", value == null || value === "" ? "—" : String(value)));
}

// Inline text separator (no bare text nodes: keeps DOM building to elements,
// mirroring the rest of the zero-build UI).
const settingsGap = () => el("span", "settings-gap", " ");

function settingsCard(title) {
  const card = el("section", "settings-card");
  card.append(el("h3", "", title));
  return card;
}

// Profile & Display card: whoami from /api/me plus the personal preference
// controls. Theme pins <html data-theme> exactly like #tb-theme; transcript
// defaults reuse the footer toggleView store keys ("show-thinking",
// "expand-tools") — localStorage only, zero backend.
function renderProfileCard(root, me) {
  const card = settingsCard("Profile & Display");
  const grid = el("div", "settings-grid");
  settingsRow(grid, "Signed in as", me.user);
  settingsRow(grid, "Display name", me.displayName);
  settingsRow(grid, "Slack user id", me.slackUserId);
  settingsRow(grid, "Role", me.role || "none");
  card.append(grid);

  const prefs = el("div", "settings-prefs");
  // Theme: auto (no stored choice, CSS follows the OS) | light | dark.
  const themeLabel = el("label", "settings-pref", "Theme ");
  const themeSel = el("select");
  for (const opt of ["auto", "light", "dark"]) {
    const o = el("option", "", opt);
    o.value = opt;
    if ((store.get("theme", null) || "auto") === opt) o.selected = true;
    themeSel.append(o);
  }
  themeSel.onchange = () => {
    const de = document.documentElement;
    if (themeSel.value === "auto") {
      try { localStorage.removeItem("piworkbench.theme"); } catch { /* ignore */ }
      if (de && typeof de.removeAttribute === "function") de.removeAttribute("data-theme");
    } else {
      store.set("theme", themeSel.value);
      if (de && typeof de.setAttribute === "function") de.setAttribute("data-theme", themeSel.value);
    }
    applyThemeChoice();
  };
  themeLabel.append(themeSel);
  prefs.append(themeLabel);
  // Transcript defaults: mirror the footer #f-view-thinking / #f-view-tools
  // toggles (same store keys + body classes, so both surfaces agree).
  for (const [cls, label] of [["show-thinking", "Show thinking"], ["expand-tools", "Expand tools"]]) {
    const lb = el("label", "settings-pref");
    const cb = el("input");
    cb.type = "checkbox";
    cb.checked = !!store.get(cls, false);
    cb.onchange = () => {
      document.body.classList.toggle(cls, cb.checked);
      store.set(cls, cb.checked);
      // Keep the footer's thinking/tools labels in sync with the checkbox the
      // moment it flips (the footer chip text is only repainted by
      // paintFooter()).
      if (typeof paintFooter === "function") paintFooter();
    };
    lb.append(cb, settingsGap(), el("span", "", label));
    prefs.append(lb);
  }
  card.append(prefs);
  root.append(card);
}

// Users card (admin-only): the runtime collaborator registry behind
// /api/admin/users with inline Add / Edit Role / Link Slack / Remove
// controls. The hub-side guards (self + bootstrap-seeded lockout: startup
// re-seeding would resurrect deleted rows) answer 403 and surface here as
// an inline error line.
function renderAdminUsersCard(root) {
  const card = settingsCard("Users");
  const status = el("div", "settings-users-status dim");
  const host = el("div", "settings-users");
  card.append(status, host);
  root.append(card);

  async function api(method, path, body) {
    // The hub's transport gate rejects any non-GET/HEAD request whose
    // Content-Type is not application/json (415), so bodyless mutations
    // (DELETE) must send the header too — same pattern as egress.js.
    const opts = { method };
    if (method !== "GET" && method !== "HEAD") {
      opts.headers = { "Content-Type": "application/json" };
    }
    if (body !== undefined) {
      opts.body = JSON.stringify(body);
    }
    let r;
    try {
      r = await fetch(path, opts);
    } catch {
      // Network-level failure (hub blip): fail soft like settingsFetchMe —
      // surface an inline error instead of an unhandled rejection.
      return { ok: false, status: 0, body: { error: "hub unreachable — network error" } };
    }
    const j = await r.json().catch(() => ({}));
    return { ok: r.ok, status: r.status, body: j };
  }

  // Staleness guard, mirroring renderSettings' settingsRenderSeq: two
  // overlapping reloads (e.g. one action's reload in flight while a row
  // action finishes) must not both append into host, or the card would
  // stack duplicate add forms and user tables.
  let usersSeq = 0;

  async function reload() {
    const seq = ++usersSeq;
    host.textContent = "";
    status.textContent = "";
    const res = await api("GET", "/api/admin/users");
    if (seq !== usersSeq) return; // a newer reload supersedes this one
    if (!res.ok) {
      status.textContent = res.status === 403 ? "admin access required" : "failed to load users";
      return;
    }
    const users = (res.body && res.body.users) || [];

    // Inline add form.
    const form = el("div", "settings-add-form");
    const login = el("input");
    login.placeholder = "github login";
    login.className = "settings-add-login";
    const name = el("input");
    name.placeholder = "display name";
    const roleSel = el("select");
    for (const role of ["member", "readonly", "admin"]) {
      const o = el("option", "", role);
      o.value = role;
      roleSel.append(o);
    }
    const addBtn = el("button", "mini-btn", "Add user");
    addBtn.type = "button";
    addBtn.onclick = async () => {
      const loginVal = login.value.trim();
      if (!loginVal) return;
      const r = await api("POST", "/api/admin/users", { github_login: loginVal, display_name: name.value.trim(), role: roleSel.value });
      if (!r.ok) { status.textContent = (r.body && r.body.error) || "add failed"; return; }
      await reload();
    };
    form.append(login, name, roleSel, addBtn);
    host.textContent = ""; // clear again so overlapping reloads can never stack DOM trees
    host.append(form);

    const table = el("table", "settings-users-table");
    const head = el("tr");
    for (const h of ["Display name", "GitHub login", "Slack user id", "Role", "Added at", "Last login", ""]) {
      head.append(el("th", "", h));
    }
    table.append(head);
    const date = (v) => (v ? String(v).slice(0, 10) : "—");
    for (const u of users) {
      const tr = el("tr");
      for (const v of [u.display_name, u.github_login, u.slack_user_id, u.role, date(u.added_at), u.last_login_at ? date(u.last_login_at) : "never"]) {
        tr.append(el("td", "", v || "—"));
      }
      const td = el("td", "settings-users-actions");
      const editRole = el("button", "mini-btn", "Edit role");
      editRole.type = "button";
      editRole.onclick = async () => {
        const next = window.prompt(`Role for ${u.github_login} (admin/member/readonly):`, u.role);
        if (!next || next.trim() === u.role) return;
        const r = await api("PATCH", "/api/admin/users/" + encodeURIComponent(u.id), { role: next.trim() });
        if (!r.ok) { status.textContent = (r.body && r.body.error) || "update failed"; return; }
        await reload();
      };
      const linkSlack = el("button", "mini-btn", "Link Slack");
      linkSlack.type = "button";
      linkSlack.onclick = async () => {
        const next = window.prompt(`Slack user id for ${u.github_login} (empty unlinks):`, u.slack_user_id || "");
        if (next == null) return;
        const r = await api("PATCH", "/api/admin/users/" + encodeURIComponent(u.id), { slack_user_id: next.trim() });
        if (!r.ok) { status.textContent = (r.body && r.body.error) || "update failed"; return; }
        await reload();
      };
      const remove = el("button", "mini-btn", "Remove");
      remove.type = "button";
      remove.onclick = async () => {
        if (!window.confirm(`Remove ${u.github_login || u.display_name || u.id}?`)) return;
        const r = await api("DELETE", "/api/admin/users/" + encodeURIComponent(u.id));
        if (!r.ok) { status.textContent = (r.body && r.body.error) || "remove failed"; return; }
        await reload();
      };
      td.append(editRole, settingsGap(), linkSlack, settingsGap(), remove);
      tr.append(td);
      table.append(tr);
    }
    host.append(table);
  }

  void reload();
}

async function renderSettings() {
  const root = $("#settings-view");
  if (!root) return;
  const seq = ++settingsRenderSeq;
  root.textContent = "";
  root.append(el("h2", "settings-title", "settings"));
  const me = await settingsFetchMe();
  if (seq !== settingsRenderSeq) return; // a newer render superseded this one
  renderProfileCard(root, me);
  // The Users table is admin-only, gated by the role /api/me reports — the
  // API independently enforces the same gate (403) regardless.
  if (me.role === "admin") renderAdminUsersCard(root);
}