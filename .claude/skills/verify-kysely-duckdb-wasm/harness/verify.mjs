#!/usr/bin/env node
import { execFileSync, spawn } from 'node:child_process'
import { createHash } from 'node:crypto'
import {
  cpSync,
  existsSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs'
import { createRequire } from 'node:module'
import { createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const HARNESS = dirname(fileURLToPath(import.meta.url))
const REPO = resolve(HARNESS, '../../../..')
const RUNS = join(tmpdir(), 'kdw-verify')
const ARTIFACTS = join(REPO, 'verify-artifacts')
const FEATURES = [
  'table-mappings',
  'crud',
  'datatypes',
  'introspection',
  'ctas',
]
const repoPkg = JSON.parse(readFileSync(join(REPO, 'package.json'), 'utf8'))

const [command, ...rest] = process.argv.slice(2)
const flags = {}
const positional = []
for (let i = 0; i < rest.length; i++) {
  if (rest[i].startsWith('--')) flags[rest[i].slice(2)] = rest[++i]
  else positional.push(rest[i])
}

const runDir = (id) => join(RUNS, id)
const statePath = (id) => join(runDir(id), 'state.json')
const readState = (id) => {
  if (!id) fail('pass --run-id <id> (printed by launch)')
  if (!existsSync(statePath(id))) fail(`no run ${id} under ${RUNS}`)
  return JSON.parse(readFileSync(statePath(id), 'utf8'))
}
function fail(message) {
  console.error(`verify: ${message}`)
  process.exit(1)
}
const sh = (cmd, args, cwd) =>
  execFileSync(cmd, args, { cwd, stdio: ['ignore', 'pipe', 'inherit'] })
    .toString()
    .trim()
const sha256 = (path) =>
  createHash('sha256').update(readFileSync(path)).digest('hex')
const isAlive = (pid) => {
  try {
    process.kill(pid, 0)
    return true
  } catch {
    return false
  }
}
const freePort = () =>
  new Promise((ok) => {
    const srv = createServer()
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address()
      srv.close(() => ok(port))
    })
  })
const sleep = (ms) => new Promise((ok) => setTimeout(ok, ms))

async function launch() {
  const id = flags['run-id'] ?? `${Date.now()}-${process.pid}`
  const dir = runDir(id)
  if (existsSync(dir)) fail(`run ${id} already exists at ${dir}`)
  mkdirSync(dir, { recursive: true })

  console.error(`verify: building ${repoPkg.name}@${repoPkg.version}`)
  sh('pnpm', ['run', 'build'], REPO)
  sh('pnpm', ['pack', '--pack-destination', dir], REPO)
  const tarball = readdirSync(dir).find((f) => f.endsWith('.tgz'))
  if (!tarball) fail('pnpm pack produced no tarball')

  const app = join(dir, 'app')
  cpSync(join(HARNESS, 'consumer'), app, { recursive: true })
  const dev = repoPkg.devDependencies
  writeFileSync(
    join(app, 'package.json'),
    JSON.stringify(
      {
        name: 'kdw-verify-consumer',
        private: true,
        type: 'module',
        dependencies: {
          [repoPkg.name]: `file:../${tarball}`,
          '@duckdb/duckdb-wasm': dev['@duckdb/duckdb-wasm'],
          'apache-arrow': dev['apache-arrow'],
          kysely: dev.kysely,
        },
        devDependencies: { vite: '^8.0.0' },
      },
      null,
      2,
    ),
  )
  console.error('verify: installing the packed tarball into the consumer app')
  sh('pnpm', ['install', '--ignore-workspace'], app)

  const port = await freePort()
  const log = join(dir, 'vite.log')
  const logFd = openSync(log, 'w')
  const child = spawn(
    join(app, 'node_modules/.bin/vite'),
    ['--host', '127.0.0.1', '--port', String(port), '--strictPort'],
    { cwd: app, detached: true, stdio: ['ignore', logFd, logFd] },
  )
  child.unref()
  const state = {
    id,
    dir,
    app,
    tarball: join(dir, tarball),
    port,
    url: `http://127.0.0.1:${port}/`,
    pid: child.pid,
    version: repoPkg.version,
  }
  writeFileSync(statePath(id), JSON.stringify(state, null, 2))

  for (let i = 0; i < 60; i++) {
    try {
      const res = await fetch(state.url)
      if (res.ok && (await res.text()).includes('data-app="kdw-verify"')) {
        console.log(id)
        return
      }
    } catch {}
    await sleep(500)
  }
  fail(
    `vite did not serve ${state.url} within 30s (run cleanup --run-id ${id})`,
  )
}

async function doctor(id) {
  const state = readState(id)
  const installed = join(state.app, 'node_modules', repoPkg.name)
  const checks = {
    processAlive: isAlive(state.pid),
    pageServed: false,
    workerServed: false,
    installedVersion: existsSync(join(installed, 'package.json'))
      ? JSON.parse(readFileSync(join(installed, 'package.json'), 'utf8'))
          .version
      : null,
    distMatchesRepoBuild:
      existsSync(join(installed, 'dist/index.js')) &&
      sha256(join(installed, 'dist/index.js')) ===
        sha256(join(REPO, 'dist/index.js')),
    chromiumLaunches: false,
  }
  try {
    const res = await fetch(state.url)
    checks.pageServed =
      res.ok && (await res.text()).includes('data-app="kdw-verify"')
    const worker = await fetch(
      `${state.url}node_modules/@duckdb/duckdb-wasm/dist/duckdb-browser-eh.worker.js`,
    )
    checks.workerServed = worker.ok
  } catch {}
  try {
    const browser = await loadPlaywright().chromium.launch({ headless: true })
    await browser.close()
    checks.chromiumLaunches = true
  } catch {}
  const healthy =
    checks.processAlive &&
    checks.pageServed &&
    checks.workerServed &&
    checks.installedVersion === repoPkg.version &&
    checks.distMatchesRepoBuild &&
    checks.chromiumLaunches
  console.log(
    JSON.stringify({ run: id, url: state.url, healthy, checks }, null, 2),
  )
  if (!healthy) process.exit(1)
}

function loadPlaywright() {
  return createRequire(join(REPO, 'package.json'))('playwright')
}

async function drive(id, feature) {
  if (!FEATURES.includes(feature))
    fail(`unknown feature ${feature}; one of ${FEATURES.join(', ')}`)
  const state = readState(id)
  const out = join(ARTIFACTS, id, feature)
  mkdirSync(out, { recursive: true })
  const browser = await loadPlaywright().chromium.launch({ headless: true })
  const consoleLines = []
  try {
    const page = await browser.newPage({
      viewport: { width: 1100, height: 900 },
    })
    page.on('console', (m) => consoleLines.push(`[${m.type()}] ${m.text()}`))
    page.on('pageerror', (e) => consoleLines.push(`[pageerror] ${e.message}`))
    await page.goto(`${state.url}?feature=${feature}`)
    const result = page.locator('#result[data-status]')
    await result.waitFor({ timeout: 60_000 })
    const status = await result.getAttribute('data-status')
    const report = JSON.parse(await result.textContent())
    writeFileSync(join(out, 'result.json'), JSON.stringify(report, null, 2))
    await page.screenshot({ path: join(out, 'screenshot.png'), fullPage: true })
    writeFileSync(join(out, 'console.log'), consoleLines.join('\n'))
    const passed = report.checks.filter((c) => c.ok).length
    console.log(
      `${feature}: ${status} (${passed}/${report.checks.length} checks) -> ${out}`,
    )
    return status === 'pass'
  } catch (e) {
    writeFileSync(join(out, 'console.log'), consoleLines.join('\n'))
    console.log(`${feature}: error ${e.message} -> ${out}`)
    return false
  } finally {
    await browser.close()
  }
}

function cleanup(id) {
  const state = readState(id)
  if (isAlive(state.pid)) {
    try {
      process.kill(-state.pid, 'SIGTERM')
    } catch {
      process.kill(state.pid, 'SIGTERM')
    }
  }
  rmSync(state.dir, { recursive: true, force: true })
  console.log(`cleaned run ${id}; evidence kept at ${join(ARTIFACTS, id)}`)
}

switch (command) {
  case 'launch':
    await launch()
    break
  case 'doctor':
    await doctor(flags['run-id'])
    break
  case 'drive': {
    let ok = true
    for (const f of positional) ok = (await drive(flags['run-id'], f)) && ok
    process.exit(ok ? 0 : 1)
    break
  }
  case 'cleanup':
    cleanup(flags['run-id'])
    break
  default:
    fail(
      'usage: verify.mjs launch [--run-id id] | doctor --run-id id | drive --run-id id <feature...> | cleanup --run-id id',
    )
}
