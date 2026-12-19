// Unit tests for the VitePress site content (run with: node --test site/)
// Guards the Tutorial 03/04 additions (issue #465):
//  - every values.yaml key quoted in tutorial 03 exists in the chart values
//  - the sidebar config lists tutorials 00–04
//  - both new tutorials keep the established shape (numbered sections + Verify)
import { readFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import test from 'node:test'
import assert from 'node:assert/strict'

const here = dirname(fileURLToPath(import.meta.url))
const repoRoot = resolve(here, '..')
const tutorialsDir = join(here, 'tutorials')

const read = (p) => readFileSync(p, 'utf8')

const tutorial02 = read(join(tutorialsDir, '02-ha-and-oauth.md'))
const tutorial03 = read(join(tutorialsDir, '03-sandbox-security.md'))
const tutorial04 = read(join(tutorialsDir, '04-factory-workflow.md'))
const valuesYaml = read(join(repoRoot, 'charts', 'k8s-agents', 'values.yaml'))
const configMts = read(join(here, '.vitepress', 'config.mts'))

// Every `sandbox.egress.*` / `sandbox.githubApp.*` key quoted in tutorial 03
// must exist verbatim in charts/k8s-agents/values.yaml (the issue's
// verification asks for a grep of each key).
const valuesKeysQuotedIn03 = [
  'backend',
  'dynamicGrants',
  'enabled',
  'decisionPointImage',
  'proctorAddress',
  'proctorCAConfigMap',
  'proctorTokenAudience',
  'approvals',
  'kubernetesApiCidrs',
  'gateAddress',
  'gateCAConfigMap',
  'gateAudience',
  'gateDNSServers',
  'sinkAddress',
  'sinkNamespace',
  'githubApp',
  'appId',
  'installationId',
  'broker',
]

test('tutorial 03 quotes only values.yaml keys that exist in the chart', () => {
  for (const key of valuesKeysQuotedIn03) {
    const inTutorial = new RegExp(`\\b${key}\\b`).test(tutorial03)
    const inValues = new RegExp(`^\\s*${key}:`, 'm').test(valuesYaml)
    assert.ok(inTutorial, `tutorial 03 must quote ${key}`)
    assert.ok(inValues, `${key} missing from charts/k8s-agents/values.yaml`)
  }
})

test('tutorial 03 covers the ratified EGR ids and the denial contract', () => {
  // EGR ids verified in pkg/k8s/render.go / pkg/k8s/egresssink.go.
  for (const id of ['EGR-00', 'EGR-01', 'EGR-03', 'EGR-15b']) {
    assert.ok(tutorial03.includes(id), `tutorial 03 must mention ${id}`)
  }
  // The "1B-Gate" phrasing is only allowed with confirmed upstream naming.
  assert.ok(!tutorial03.includes('1B-Gate'), 'unconfirmed "1B-Gate" phrasing')
  // Ends with the kubectl check that a non-allowlisted host is denied.
  assert.ok(tutorial03.includes('403 EGRESS_HOST_NOT_ALLOWED'))
  assert.match(tutorial03, /## Verify/)
  assert.match(tutorial03, /## 1\./)
})

test('tutorial 04 covers the factory loop and cross-links the DAG guide', () => {
  // Markdown line-wrapping may split phrases, so compare on whitespace-normalized text.
  const norm = (s) => s.replace(/\s+/g, ' ')
  const t04 = norm(tutorial04)
  for (const needle of [
    'planner',
    'queued-solve',
    'wake_policy',
    'View CI Review',
    'Pre-release Audit',
    'Also create GitHub Release',
    '/guide/factory-and-flow',
    'POST /api/board/issues',
    'POST /api/board/solve',
  ]) {
    assert.ok(t04.includes(norm(needle)), `tutorial 04 must mention ${needle}`)
  }
  assert.match(tutorial04, /## Verify/)
  assert.match(tutorial04, /## 1\./)
})

// Guards the Slack-native additions to tutorial 04 (issue #676): slash
// commands, in-thread ! commands, the default reaction map, Slackifier
// LLM features, and the SESSION_HUB_BOT trigger-gate note.
test('tutorial 04 covers the Slack-native workflow surface', () => {
  const norm = (s) => s.replace(/\s+/g, ' ')
  const t04 = norm(tutorial04)
  for (const needle of [
    '/plan',
    '/audit <owner/repo>',
    '!submit [solve|queue]',
    '!close',
    'SLACK_REACTION_ACTIONS',
    '+1=create-issue',
    'white_check_mark=create-and-solve',
    'x=request-feedback',
    '-1=request-feedback',
    'SLACK_LLM_ENDPOINT',
    'SLACK_APP_TOKEN',
    'SLACK_ALLOWED_USERS',
    'SLACK_USER_MAP',
    'reactions:read',
    'SESSION_HUB_BOT',
    'agent-solve-issue.yml',
    'agent-fix-pr.yml',
    'agents/planner.md',
  ]) {
    assert.ok(t04.includes(norm(needle)), `tutorial 04 must mention ${needle}`)
  }
})

// Guards the repo-scope RBAC additions to tutorial 02 (issue #676).
test('tutorial 02 covers repo-scope RBAC and its prerequisites', () => {
  const norm = (s) => s.replace(/\s+/g, ' ')
  const t02 = norm(tutorial02)
  for (const needle of [
    '--auth-repo-scope',
    'SESSION_AUTH_REPO_SCOPE',
    'SESSION_AUTH_ADMIN_USERS',
    '--auth-admin-users',
    'SLACK_USER_MAP',
    '--slack-user-map',
    '--auth-mode=proxy-headers',
    'Members: read',
    'fails closed deny-all',
    '--role=ingestor',
  ]) {
    assert.ok(t02.includes(norm(needle)), `tutorial 02 must mention ${needle}`)
  }
})

test('sidebar lists tutorials 00 through 04', () => {
  for (const entry of [
    { text: '00 — Local dev in 60s', link: '/tutorials/00-local-dev' },
    { text: '01 — First Kubernetes deploy', link: '/tutorials/01-first-k8s-deploy' },
    { text: '02 — HA + OAuth', link: '/tutorials/02-ha-and-oauth' },
    { text: '03 — Sandbox security', link: '/tutorials/03-sandbox-security' },
    { text: '04 — Factory workflow', link: '/tutorials/04-factory-workflow' },
  ]) {
    assert.ok(
      configMts.includes(`{ text: '${entry.text}', link: '${entry.link}' }`),
      `sidebar missing entry: ${entry.text}`,
    )
  }
})

// Issue #675: the landing page must reflect the Slack-native factory
// workflow, repo-scope RBAC, S3/Azure Blob stores, and the planner agent.
const indexMd = read(join(here, 'index.md'))

test('index.md advertises the Slack-native factory workflow', () => {
  for (const needle of [
    '/plan',
    '/audit',
    '/solve',
    '/fix',
    '/create',
    '!submit',
    '!solve',
    '!close',
    '--slack-llm-endpoint',
  ]) {
    assert.ok(indexMd.includes(needle), `index.md must mention ${needle}`)
  }
})

test('index.md documents repo-scope RBAC and S3/Azure Blob stores', () => {
  for (const needle of [
    '--auth-repo-scope',
    '--slack-user-map',
    'SESSION_AUTH_ADMIN_USERS',
    '--s3-bucket',
    '--abs-container',
  ]) {
    assert.ok(indexMd.includes(needle), `index.md must mention ${needle}`)
  }
})

test('index.md links the planner agent and the factory-workflow tutorial', () => {
  assert.ok(
    indexMd.includes('agents/planner.md'),
    'index.md must link agents/planner.md',
  )
  assert.ok(
    indexMd.includes('/tutorials/04-factory-workflow'),
    'index.md must cross-link tutorial 04',
  )
})