// Unit tests for scripts/sync-docs.mjs (run with: node --test site/scripts/)
import { execFileSync } from 'node:child_process'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import test from 'node:test'
import assert from 'node:assert/strict'

const here = dirname(fileURLToPath(import.meta.url))
const script = resolve(here, 'sync-docs.mjs')
const repoRoot = resolve(here, '..', '..')

function runSync(repoRoot, siteRoot) {
  return execFileSync(process.execPath, [script, repoRoot, siteRoot], {
    encoding: 'utf8',
  })
}

function makeTmp() {
  return mkdtempSync(join(tmpdir(), 'ick-sync-docs-'))
}

test('missing docs/ exits 0 and emits an empty sidebar', () => {
  const root = makeTmp()
  try {
    const repo = join(root, 'repo')
    const site = join(root, 'site')
    mkdirSync(repo, { recursive: true }) // no docs/ at all
    const out = runSync(repo, site)
    assert.match(out, /synced 0 doc\(s\)/)
    const sidebar = JSON.parse(readFileSync(join(site, 'docs', '_sidebar.json'), 'utf8'))
    assert.deepEqual(sidebar, [])
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
})

test('copies docs/*.md and emits an H1-titled sidebar, sorted', () => {
  const root = makeTmp()
  try {
    const repo = join(root, 'repo')
    const site = join(root, 'site')
    mkdirSync(join(repo, 'docs'), { recursive: true })
    writeFileSync(join(repo, 'docs', 'b-second.md'), 'no heading here\n')
    writeFileSync(join(repo, 'docs', 'a-first.md'), '# Getting Started\n\nbody\n')
    writeFileSync(join(repo, 'docs', 'ignored.txt'), 'not markdown\n')
    runSync(repo, site)
    const sidebar = JSON.parse(readFileSync(join(site, 'docs', '_sidebar.json'), 'utf8'))
    assert.deepEqual(sidebar, [
      { text: 'Getting Started', link: '/docs/a-first.md' },
      { text: 'b-second', link: '/docs/b-second.md' },
    ])
    assert.equal(readFileSync(join(site, 'docs', 'a-first.md'), 'utf8'), '# Getting Started\n\nbody\n')
    assert.equal(
      readFileSync(join(site, 'docs', '_sidebar.json'), 'utf8').endsWith('\n'),
      true,
    )
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
})

test('empty docs/ directory exits 0 with an empty sidebar', () => {
  const root = makeTmp()
  try {
    const repo = join(root, 'repo')
    const site = join(root, 'site')
    mkdirSync(join(repo, 'docs'), { recursive: true })
    runSync(repo, site)
    const sidebar = JSON.parse(readFileSync(join(site, 'docs', '_sidebar.json'), 'utf8'))
    assert.deepEqual(sidebar, [])
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
})

test('repo docs/ARCHITECTURE.md syncs into the site with a titled sidebar entry', (t) => {
  const arch = join(repoRoot, 'docs', 'ARCHITECTURE.md')
  if (!existsSync(arch)) {
    t.skip('docs/ARCHITECTURE.md not present in this checkout')
    return
  }
  const root = makeTmp()
  try {
    const site = join(root, 'site')
    runSync(repoRoot, site)
    const sidebar = JSON.parse(readFileSync(join(site, 'docs', '_sidebar.json'), 'utf8'))
    assert.ok(
      sidebar.some((entry) => entry.link === '/docs/ARCHITECTURE.md' && entry.text === 'Architecture'),
      `sidebar should include ARCHITECTURE.md, got ${JSON.stringify(sidebar)}`,
    )
    assert.equal(
      readFileSync(join(site, 'docs', 'ARCHITECTURE.md'), 'utf8'),
      readFileSync(arch, 'utf8'),
    )
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
})

test('docs/ARCHITECTURE.md Mermaid blocks are fence-balanced with known diagram types', (t) => {
  const arch = join(repoRoot, 'docs', 'ARCHITECTURE.md')
  if (!existsSync(arch)) {
    t.skip('docs/ARCHITECTURE.md not present in this checkout')
    return
  }
  const lines = readFileSync(arch, 'utf8').split('\n')
  const fenceRe = /^```(\w*)\s*$/
  let inFence = false
  let openFence = ''
  let mermaidBlocks = 0
  for (const [i, line] of lines.entries()) {
    const m = fenceRe.exec(line)
    if (!m) continue
    if (!inFence) {
      inFence = true
      openFence = m[1]
      if (m[1] === 'mermaid') {
        mermaidBlocks++
        // First line after ```mermaid must name the diagram type.
        const next = lines[i + 1] ?? ''
        assert.match(
          next,
          /^(sequenceDiagram|stateDiagram-v2|flowchart|graph)\b/,
          `mermaid block at line ${i + 1} should start with a diagram type, got ${JSON.stringify(next)}`,
        )
      }
    } else {
      assert.equal(m[1], '', `unclosed/unterminated fence at line ${i + 1}`)
      inFence = false
      openFence = ''
    }
  }
  assert.equal(inFence, false, 'unterminated code fence at end of file')
  assert.equal(mermaidBlocks, 2, 'expected exactly two Mermaid diagrams')
})

test('real repo docs/OPERATIONS.md syncs with an H1-titled sidebar entry', () => {
  const repo = resolve(here, '..', '..')
  const site = makeTmp()
  try {
    const out = runSync(repo, site)
    assert.match(out, /synced [1-9]\d* doc\(s\)/)
    const sidebar = JSON.parse(readFileSync(join(site, 'docs', '_sidebar.json'), 'utf8'))
    const entry = sidebar.find((e) => e.link === '/docs/OPERATIONS.md')
    assert.ok(entry, 'sidebar must include OPERATIONS.md')
    assert.equal(entry.text, 'Operations Guide')
    assert.equal(
      readFileSync(join(site, 'docs', 'OPERATIONS.md'), 'utf8'),
      readFileSync(join(repo, 'docs', 'OPERATIONS.md'), 'utf8'),
    )
  } finally {
    rmSync(site, { recursive: true, force: true })
  }
})

test('stale markdown from a previous sync is removed', () => {
  const root = makeTmp()
  try {
    const repo = join(root, 'repo')
    const site = join(root, 'site')
    mkdirSync(join(repo, 'docs'), { recursive: true })
    writeFileSync(join(repo, 'docs', 'kept.md'), '# Kept\n')
    runSync(repo, site)
    // Simulate a removed source + stale copy in site/docs.
    writeFileSync(join(site, 'docs', 'gone.md'), '# Gone\n')
    rmSync(join(repo, 'docs', 'kept.md'))
    runSync(repo, site)
    const sidebar = JSON.parse(readFileSync(join(site, 'docs', '_sidebar.json'), 'utf8'))
    assert.deepEqual(sidebar, [])
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
})

test('the real repo docs/SECURITY.md syncs into the site with an H1-titled sidebar entry', () => {
  // Reads the real repo docs/ (source of the canonical security reference,
  // issue #462) into a throwaway site dir — never touches site/docs.
  const repoRoot = resolve(here, '..', '..')
  const securitySrc = join(repoRoot, 'docs', 'SECURITY.md')
  assert.ok(existsSync(securitySrc), 'docs/SECURITY.md must exist (issue #462)')
  const root = makeTmp()
  try {
    const site = join(root, 'site')
    const out = runSync(repoRoot, site)
    assert.match(out, /synced [1-9]\d* doc\(s\)/)
    const sidebar = JSON.parse(readFileSync(join(site, 'docs', '_sidebar.json'), 'utf8'))
    const entry = sidebar.find((e) => e.link === '/docs/SECURITY.md')
    assert.ok(entry, 'sidebar must include SECURITY.md')
    assert.equal(entry.text, 'Security')
    assert.equal(
      readFileSync(join(site, 'docs', 'SECURITY.md'), 'utf8'),
      readFileSync(securitySrc, 'utf8'),
    )
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
})