import { CompiledQuery, sql } from 'kysely'
import { expect, test } from 'vitest'
import { setupDb } from './test_common'

test('a UNION member reads back as a value of its own type', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT
      union_value(v := (-123.4)::DECIMAL(4, 1)) AS amount,
      union_value(v := 42::DECIMAL(10, 0)) AS whole,
      union_value(v := 170141183460469231731687303715884105727::HUGEINT) AS huge,
      union_value(v := 9007199254740993::BIGINT) AS big,
      union_value(v := TIMESTAMP '2024-01-02 03:04:05.678') AS seen_at,
      union_value(v := DATE '2024-01-02') AS on_day,
      union_value(v := TIME '12:34:56.789012') AS at_time,
      union_value(v := '\\x00\\xAA'::BLOB) AS bytes,
      union_value(v := INTERVAL '1 month 2 days 00:00:03') AS span,
      union_value(v := {'x': 1, 'y': DATE '2024-01-02'}) AS pos,
      union_value(v := [1, NULL, 3]) AS numbers,
      union_value(v := [DATE '2024-01-02', NULL]::DATE[2]) AS days,
      union_value(v := MAP {'k': INTERVAL 1 DAY}) AS attrs,
      union_value(v := NULL::INTEGER) AS missing,
      union_value(v := [{'l': [MAP {'k': DATE '2024-01-02'}]}]) AS deep,
      union_value(v := 'sad'::ENUM('sad', 'ok')) AS mood`),
  )
  expect(r.rows).toEqual([
    {
      amount: -123.4,
      whole: 42n,
      huge: 170141183460469231731687303715884105727n,
      big: 9007199254740993n,
      seen_at: new Date(Date.UTC(2024, 0, 2, 3, 4, 5, 678)),
      on_day: new Date(Date.UTC(2024, 0, 2)),
      at_time: '12:34:56.789012',
      bytes: new Uint8Array([0x00, 0xaa]),
      span: { months: 1, days: 2, micros: 3_000_000 },
      pos: { x: 1, y: new Date(Date.UTC(2024, 0, 2)) },
      numbers: [1, null, 3],
      days: [new Date(Date.UTC(2024, 0, 2)), null],
      attrs: [{ key: 'k', value: { months: 0, days: 1, micros: 0 } }],
      missing: null,
      deep: [{ l: [[{ key: 'k', value: new Date(Date.UTC(2024, 0, 2)) }]] }],
      mood: 'sad',
    },
  ])
})

test('a UNION member reads the same inside a LIST, a STRUCT and a MAP', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT
      [union_value(v := DATE '2024-01-02'), union_value(v := DATE '2024-01-03')] AS in_list,
      {'u': union_value(v := 1.5::DECIMAL(4, 1)), 'n': 1} AS in_struct,
      MAP {'k': union_value(v := TIME '12:34:56')} AS in_map`),
  )
  expect(r.rows).toEqual([
    {
      in_list: [new Date(Date.UTC(2024, 0, 2)), new Date(Date.UTC(2024, 0, 3))],
      in_struct: { u: 1.5, n: 1 },
      in_map: [{ key: 'k', value: '12:34:56' }],
    },
  ])
})

const UNION_TYPE =
  'UNION(amount DECIMAL(18, 3), seen_at TIMESTAMP, numbers INTEGER[])'
type MixedRow = {
  i: number
  v: number | Date | (number | null)[] | null
}
const mixedUnions = sql<MixedRow>`(SELECT i::INTEGER AS i, CASE i % 4
    WHEN 0 THEN union_value(amount := (i + 0.5)::DECIMAL(18, 3))::${sql.raw(UNION_TYPE)}
    WHEN 1 THEN (union_value(seen_at := TIMESTAMP '2024-01-02 03:04:05' + to_days(i::INTEGER)))::${sql.raw(UNION_TYPE)}
    WHEN 2 THEN union_value(numbers := [i::INTEGER, NULL])::${sql.raw(UNION_TYPE)}
    ELSE NULL::${sql.raw(UNION_TYPE)}
  END AS v
  FROM range(5000) t(i))`
const batchEdges = [0, 1, 2, 3, 2047, 2048, 2049, 2050, 4999]
const mixed = (i: number): MixedRow => {
  switch (i % 4) {
    case 0:
      return { i, v: i + 0.5 }
    case 1:
      return { i, v: new Date(Date.UTC(2024, 0, 2, 3, 4, 5) + i * 86_400_000) }
    case 2:
      return { i, v: [i, null] }
    default:
      return { i, v: null }
  }
}

test('each row of a UNION column reads the member that row holds', async () => {
  const kysely = await setupDb()

  const rows = await kysely
    .selectFrom(mixedUnions.as('t'))
    .selectAll()
    .orderBy('i')
    .execute()
  expect(batchEdges.map((i) => rows[i])).toEqual(batchEdges.map(mixed))
  expect(rows).toEqual(Array.from({ length: 5000 }, (_, i) => mixed(i)))
})

test('UNION rows stay correct when streamed', async () => {
  const kysely = await setupDb()

  const rows: MixedRow[] = []
  for await (const row of kysely
    .selectFrom(mixedUnions.as('t'))
    .selectAll()
    .orderBy('i')
    .stream()) {
    rows.push(row)
  }
  expect(batchEdges.map((i) => rows[i])).toEqual(batchEdges.map(mixed))
  expect(rows).toEqual(Array.from({ length: 5000 }, (_, i) => mixed(i)))
})

test('a UNION member reads the same as the value in its own column', async () => {
  const kysely = await setupDb()
  const columns = {
    big: '9007199254740993::BIGINT',
    huge: '170141183460469231731687303715884105727::HUGEINT',
    amount: '(-12345.678)::DECIMAL(18, 3)',
    amounts: '[1.5, NULL]',
    at_time: "TIME '12:34:56.789'",
    on_day: "DATE '2024-01-02'",
    seen_at: "TIMESTAMP '2024-01-02 03:04:05.678'",
    bytes: "'\\x00\\xAA'::BLOB",
    pos: "{'x': 1, 'y': 'p'}",
    attrs: "MAP {'k': 'v'}",
    span: "INTERVAL '1 month 2 days'",
  }
  const names = Object.keys(columns)
  const selectList = Object.entries(columns)
    .map(([name, expression]) => `${expression} AS ${name}`)
    .join(', ')

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT *,
      ${names.map((name) => `union_value(v := ${name}) AS picked_${name}`).join(', ')}
      FROM (SELECT ${selectList})`),
  )
  const row = r.rows[0]
  for (const name of names) {
    expect(row[`picked_${name}`]).toEqual(row[name])
  }
})
