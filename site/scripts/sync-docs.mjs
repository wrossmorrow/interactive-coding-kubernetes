#!/usr/bin/env node
// sync-docs.mjs — copies docs/*.md (repo root) into site/docs/ and emits
// site/docs/_sidebar.json consumed by .vitepress/config.mts.
//
// The repo may not have a docs/ directory (or it may be empty). The script
// tolerates that: it copies nothing, emits a valid empty-sidebar JSON, and
// exits 0 so `npm run build` never fails on a fresh checkout.
//
// Usage: node scripts/sync-docs.mjs [repoRoot] [siteRoot]
// (arguments exist mainly for unit tests; defaults are the real repo paths.)

import {
  cpSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const here = dirname(fileURLToPath(import.meta.url))
const defaultSiteRoot = resolve(here, '..')
const defaultRepoRoot = resolve(defaultSiteRoot, '..')

const repoRoot = resolve(process.argv[2] ?? defaultRepoRoot)
const siteRoot = resolve(process.argv[3] ?? defaultSiteRoot)
const srcDocs = join(repoRoot, 'docs')
const outDocs = join(siteRoot, 'docs')
const sidebarPath = join(outDocs, '_sidebar.json')

// Derive a sidebar label: first markdown H1 in the file, else the filename.
function titleFor(filePath, fallback) {
  try {
    const content = readFileSync(filePath, 'utf8')
    const match = content.match(/^#\s+(.+?)\s*$/m)
    if (match) return match[1].trim()
  } catch {
    // fall through to the filename
  }
  return fallback.replace(/\.md$/, '')
}

function main() {
  mkdirSync(outDocs, { recursive: true })

  // Clear previously synced markdown so removed sources disappear from the
  // site (the sidebar JSON is regenerated below).
  for (const entry of readdirSync(outDocs)) {
    if (entry.endsWith('.md')) rmSync(join(outDocs, entry))
  }

  const sidebar = []
  if (existsSync(srcDocs)) {
    const files = readdirSync(srcDocs)
      .filter((name) => name.endsWith('.md'))
      .sort()
    for (const name of files) {
      const src = join(srcDocs, name)
      const dest = join(outDocs, name)
      cpSync(src, dest)
      sidebar.push({ text: titleFor(src, name), link: `/docs/${name}` })
    }
  }

  writeFileSync(sidebarPath, `${JSON.stringify(sidebar, null, 2)}\n`)
  console.log(
    `sync-docs: synced ${sidebar.length} doc(s) from ${srcDocs} -> ${outDocs}` +
      (sidebar.length === 0 ? ' (no docs/ or no markdown found; empty sidebar emitted)' : ''),
  )
}

main()