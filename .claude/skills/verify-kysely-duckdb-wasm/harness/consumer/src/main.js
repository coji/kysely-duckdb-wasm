import { DuckDbDialect } from '@coji/kysely-duckdb-wasm'
import * as duckdb from '@duckdb/duckdb-wasm'
import duckdbWorker from '@duckdb/duckdb-wasm/dist/duckdb-browser-eh.worker.js?worker'
import duckdbWasm from '@duckdb/duckdb-wasm/dist/duckdb-eh.wasm?url'
import { Kysely } from 'kysely'

const features = {
  'table-mappings': () => import('./features/table-mappings.js'),
  crud: () => import('./features/crud.js'),
  datatypes: () => import('./features/datatypes.js'),
  introspection: () => import('./features/introspection.js'),
  ctas: () => import('./features/ctas.js'),
}

const normalize = (v) => {
  if (typeof v === 'bigint') return `${v}n`
  if (v instanceof Date) return `Date(${v.toISOString()})`
  if (v instanceof Uint8Array) return `Uint8Array[${[...v].join(',')}]`
  if (Array.isArray(v)) return v.map(normalize)
  if (v && typeof v === 'object')
    return Object.fromEntries(
      Object.entries(v).map(([k, x]) => [k, normalize(x)]),
    )
  return v
}

const feature = new URLSearchParams(location.search).get('feature')
const report = { feature, checks: [], error: null }
const check = (name, actual, expected) => {
  const a = normalize(actual)
  const e = normalize(expected)
  report.checks.push({
    name,
    ok: JSON.stringify(a) === JSON.stringify(e),
    actual: a,
    expected: e,
  })
}

async function main() {
  if (!features[feature]) throw new Error(`unknown feature: ${feature}`)
  const logger = new duckdb.ConsoleLogger(duckdb.LogLevel.ERROR)
  const worker = new duckdbWorker()
  const duck = new duckdb.AsyncDuckDB(logger, worker)
  await duck.instantiate(duckdbWasm)
  const createDb = (config = {}) =>
    new Kysely({
      dialect: new DuckDbDialect({
        database: duck,
        tableMappings: {},
        ...config,
      }),
    })
  const { run } = await features[feature]()
  await run({ duck, createDb, check })
}

main()
  .catch((e) => {
    report.error = String(e?.stack ?? e)
  })
  .finally(() => {
    const pass =
      !report.error &&
      report.checks.length > 0 &&
      report.checks.every((c) => c.ok)
    document.getElementById('meta').textContent =
      `feature: ${feature} / ${pass ? 'PASS' : 'FAIL'}`
    document.getElementById('checks').innerHTML =
      '<tr><th>check</th><th>result</th><th>actual</th></tr>' +
      report.checks
        .map(
          (c) =>
            `<tr><td>${c.name}</td><td class="${c.ok ? 'ok' : 'ng'}">${c.ok ? 'ok' : 'NG'}</td><td><code>${JSON.stringify(c.actual)}</code></td></tr>`,
        )
        .join('')
    report.status = pass ? 'pass' : 'fail'
    const result = document.getElementById('result')
    result.textContent = JSON.stringify(report, null, 2)
    result.dataset.status = pass ? 'pass' : 'fail'
  })
