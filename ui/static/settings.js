// ---------------------------------------------------------------- #settings view (issue #871, Phase 2 PR 2.1)
// Profile & Display for every signed-in user (personal prefs live in
// localStorage only — zero backend), the Cost Estimation Rates card
// (issue #872, Phase 3: read-only for non-admins, editable for admins —
// backed by GET/PUT /api/settings/cost-rates), plus the admin-only Users
// table backed by the /api/admin/users API (rendered only when /api/me
// reports role "admin"). The API never returns tokens/secrets.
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

// Cost Estimation Rates card (issue #872, Phase 3): the hub-wide LLM $ /
// Compute $ rate table (hub_settings "cost_rates"). Read-only for
// non-admins; admins get inline-editable inputs with Save + Reset (reset
// re-submits the server-provided defaults, and invalidates the Factory /
// Flow / Metrics cost-chip cache via costRatesReady(true)). The hub
// independently enforces the same gate (PUT answers 403 for non-admins).
const COST_RATE_FIELDS = ["input", "output", "cacheRead", "cacheWrite"];

function renderCostRatesCard(root, isAdmin) {
  const card = settingsCard("Cost Estimation Rates");
  const status = el("div", "settings-users-status dim");
  card.append(status);
  root.append(card);

  (async () => {
    let res;
    try {
      const r = await fetch("/api/settings/cost-rates");
      res = { ok: r.ok, body: r.ok ? await r.json().catch(() => ({})) : {} };
    } catch {
      res = { ok: false, body: {} };
    }
    // Stale-render guard: a newer #settings render cleared the root.
    if (!card.isConnected) return;
    if (!res.ok || !res.body.cost_rates) {
      status.textContent = "failed to load cost rates";
      return;
    }
    const rates = res.body.cost_rates;
    const defaults = res.body.defaults || null;

    // Editable form state (admins only): deep copies so Reset/Save never
    // mutate the fetched payload in place.
    const cloneModels = (m) => JSON.parse(JSON.stringify(m || {}));
    const form = {
      models: cloneModels(rates.models),
      compute: {
        cpuPerHour: Number(rates.compute && rates.compute.cpuPerHour) || 0,
        gbPerHour: Number(rates.compute && rates.compute.gbPerHour) || 0,
        ephemeralGbPerHour: Number(rates.compute && rates.compute.ephemeralGbPerHour) || 0,
      },
      // Per-kind pod-request fallbacks (issue #914) live under compute.
      // defaultPodRequests on the wire; keep them as a separate form field
      // for editing and fold them back into compute on save/reset.
      defaultPodRequests: cloneModels(rates.compute && rates.compute.defaultPodRequests),
    };

    const wrap = el("div", "settings-cost");
    card.append(wrap);

    // modelKeys: reserved "default" first, then alphabetical.
    const modelKeys = () => Object.keys(form.models).sort((a, b) => {
      if (a === "default") return -1;
      if (b === "default") return 1;
      return a.localeCompare(b);
    });
    const num = (v) => {
      const n = Number(v);
      return isFinite(n) ? n : 0;
    };
    // Default-pod-request rows are edited in human units (CPU cores, GiB);
    // the wire shape is sessions.PodRequests (cpu_millis / mem_bytes /
    // ephemeral_bytes). The reserved "default" kind sorts first.
    const POD_REQ_FIELDS = [
      { key: "cpu_millis", header: "CPU cores", toForm: (v) => num(v) / 1000, fromForm: (v) => Math.round(Math.max(0, num(v)) * 1000) },
      { key: "mem_bytes", header: "Mem GiB", toForm: (v) => num(v) / 1073741824, fromForm: (v) => Math.round(Math.max(0, num(v)) * 1073741824) },
      { key: "ephemeral_bytes", header: "Ephem GiB", toForm: (v) => num(v) / 1073741824, fromForm: (v) => Math.round(Math.max(0, num(v)) * 1073741824) },
    ];
    const podReqKeys = () => Object.keys(form.defaultPodRequests).sort((a, b) => {
      if (a === "default") return -1;
      if (b === "default") return 1;
      return a.localeCompare(b);
    });

    function draw() {
      wrap.textContent = "";
      const table = el("table", "settings-users-table");
      const head = el("tr");
      for (const h of ["Model", "Input $/1M", "Output $/1M", "Cache read $/1M", "Cache write $/1M", ""]) {
        head.append(el("th", "", h));
      }
      table.append(head);
      for (const k of modelKeys()) {
        const m = form.models[k] || {};
        const tr = el("tr");
        tr.append(el("td", "", k));
        for (const f of COST_RATE_FIELDS) {
          const td = el("td");
          if (isAdmin) {
            const inp = el("input", "settings-cost-num");
            inp.type = "number";
            inp.min = "0";
            inp.step = "any";
            inp.value = String(num(m[f]));
            inp.oninput = () => {
              if (!form.models[k]) form.models[k] = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 };
              form.models[k][f] = Math.max(0, num(inp.value));
            };
            td.append(inp);
          } else {
            td.textContent = String(num(m[f]));
          }
          tr.append(td);
        }
        // Per-row Remove (issue #924): drops just this model's key from the
        // pending form. The reserved "default" key stays locked so a stored
        // table can never price every session at $0 (the hub's
        // CostRates.Normalize re-adds it on save regardless).
        if (isAdmin && k !== "default") {
          const td = el("td", "settings-users-actions");
          const removeBtn = el("button", "mini-btn", "Remove");
          removeBtn.type = "button";
          removeBtn.onclick = () => { delete form.models[k]; status.textContent = ""; draw(); };
          td.append(removeBtn);
          tr.append(td);
        } else {
          // Header always carries the trailing action <th>; rows without an
          // action (non-admins, and admins on the reserved "default" model)
          // emit an empty trailing cell so every row aligns with the header
          // (issue #940).
          tr.append(el("td"));
        }
        table.append(tr);
      }
      wrap.append(table);

      const computeRow = el("div", "settings-cost-compute");
      const mk = (label, key) => {
        const lb = el("label", "settings-pref", `${label} `);
        if (isAdmin) {
          const inp = el("input", "settings-cost-num");
          inp.type = "number";
          inp.min = "0";
          inp.step = "any";
          inp.value = String(num(form.compute[key]));
          inp.oninput = () => { form.compute[key] = Math.max(0, num(inp.value)); };
          lb.append(inp);
        } else {
          lb.append(el("span", "", String(num(form.compute[key]))));
        }
        return lb;
      };
      computeRow.append(mk("Compute $/CPU-hr", "cpuPerHour"), mk("Compute $/GB-hr", "gbPerHour"), mk("Compute $/eph-GB-hr", "ephemeralGbPerHour"));
      wrap.append(computeRow);

      // Per-kind default pod-request fallback rows (issue #914): sessions
      // without an exact pod_requests stamp are reservation-billed on these
      // requests; the reserved "default" kind applies to any kind without an
      // explicit row. Empty table = the UI's size-preset fallback.
      const prTable = el("table", "settings-users-table");
      const prHead = el("tr");
      for (const h of ["Kind", ...POD_REQ_FIELDS.map((f) => f.header), ""]) {
        prHead.append(el("th", "", h));
      }
      prTable.append(prHead);
      for (const k of podReqKeys()) {
        const pr = form.defaultPodRequests[k] || {};
        const tr = el("tr");
        tr.append(el("td", "", k));
        for (const f of POD_REQ_FIELDS) {
          const td = el("td");
          if (isAdmin) {
            const inp = el("input", "settings-cost-num");
            inp.type = "number";
            inp.min = "0";
            inp.step = "any";
            inp.value = String(f.toForm(pr[f.key]));
            inp.oninput = () => {
              if (!form.defaultPodRequests[k]) form.defaultPodRequests[k] = { cpu_millis: 0, mem_bytes: 0, ephemeral_bytes: 0 };
              form.defaultPodRequests[k][f.key] = f.fromForm(inp.value);
            };
            td.append(inp);
          } else {
            td.textContent = String(f.toForm(pr[f.key]));
          }
          tr.append(td);
        }
        // Per-row Remove (issue #924): row-scoped delete so removing a kind
        // no longer requires "Reset to defaults" (which discards every other
        // pending rate edit). Any kind is removable, including the reserved
        // "default" — a stored table without it (or with no rows at all)
        // simply falls back to the UI size presets, like a nil map.
        if (isAdmin) {
          const td = el("td", "settings-users-actions");
          const removeBtn = el("button", "mini-btn", "Remove");
          removeBtn.type = "button";
          removeBtn.onclick = () => { delete form.defaultPodRequests[k]; status.textContent = ""; draw(); };
          td.append(removeBtn);
          tr.append(td);
        } else {
          // Trailing empty cell matching the header's action <th> (issue
          // #940), same as the model-rates table.
          tr.append(el("td"));
        }
        prTable.append(tr);
      }
      if (podReqKeys().length || isAdmin) wrap.append(prTable);

      if (isAdmin) {
        const put = async (payload) => {
          try {
            const r = await fetch("/api/settings/cost-rates", {
              method: "PUT",
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify(payload),
            });
            const j = await r.json().catch(() => ({}));
            if (!r.ok) {
              status.textContent = (j && j.error) || `save failed (HTTP ${r.status})`;
              return false;
            }
            status.textContent = "";
            // Refresh the Factory/Flow/Metrics cost chips with the new rates.
            void costRatesReady(true);
            return true;
          } catch {
            status.textContent = "hub unreachable — network error";
            return false;
          }
        };
        // The wire shape nests defaultPodRequests under compute. An empty
        // pending map is omitted from the PUT body rather than persisted as
        // {} — the hub's CostRates.Normalize treats a missing key and nil
        // identically (the UI's size-preset fallback covers both).
        const putPayload = () => {
          const compute = { ...form.compute };
          const pr = cloneModels(form.defaultPodRequests);
          if (Object.keys(pr).length) compute.defaultPodRequests = pr;
          return { models: form.models, compute };
        };
        const actions = el("div", "settings-cost-actions");
        const addBtn = el("button", "mini-btn", "Add model");
        addBtn.type = "button";
        addBtn.onclick = () => {
          const key = (window.prompt("Model id for the new rate row:") || "").trim();
          if (!key) return;
          if (form.models[key]) { status.textContent = `model ${key} already has a rate row`; return; }
          form.models[key] = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 };
          status.textContent = "";
          draw();
        };
        const addPrBtn = el("button", "mini-btn", "Add kind");
        addPrBtn.type = "button";
        addPrBtn.onclick = () => {
          const key = (window.prompt("Session kind for the new pod-request row (e.g. write-branch):") || "").trim();
          if (!key) return;
          if (form.defaultPodRequests[key]) { status.textContent = `kind ${key} already has a pod-request row`; return; }
          form.defaultPodRequests[key] = { cpu_millis: 0, mem_bytes: 0, ephemeral_bytes: 0 };
          status.textContent = "";
          draw();
        };
        const saveBtn = el("button", "mini-btn", "Save rates");
        saveBtn.type = "button";
        saveBtn.onclick = async () => {
          await put(putPayload());
        };
        const resetBtn = el("button", "mini-btn", "Reset to defaults");
        resetBtn.type = "button";
        resetBtn.onclick = async () => {
          if (!defaults || !window.confirm("Reset cost rates to the hub defaults?")) return;
          form.models = cloneModels(defaults.models);
          form.compute = {
            cpuPerHour: num(defaults.compute && defaults.compute.cpuPerHour),
            gbPerHour: num(defaults.compute && defaults.compute.gbPerHour),
            ephemeralGbPerHour: num(defaults.compute && defaults.compute.ephemeralGbPerHour),
          };
          form.defaultPodRequests = cloneModels(defaults.compute && defaults.compute.defaultPodRequests);
          draw();
          await put(putPayload());
        };
        actions.append(addBtn, addPrBtn, saveBtn, resetBtn);
        wrap.append(actions);
      }
    }

    if (res.body.updated_by) {
      status.textContent = `last updated by ${res.body.updated_by}`;
    }
    draw();
  })();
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
  // Cost Estimation Rates (issue #872): read-only for non-admins, editable
  // for admins; the API independently enforces the same write gate (403).
  renderCostRatesCard(root, me.role === "admin");
  // The Users table is admin-only, gated by the role /api/me reports — the
  // API independently enforces the same gate (403) regardless.
  if (me.role === "admin") renderAdminUsersCard(root);
}