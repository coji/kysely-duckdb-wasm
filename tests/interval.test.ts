import { CompiledQuery, sql } from 'kysely'
import { expect, test } from 'vitest'
import type {
  DuckDBWasmDataTypes,
  DuckDBWasmMap,
} from '../src/helper/datatypes'
import { setupDb } from './test_common'

type Interval = DuckDBWasmDataTypes['INTERVAL']

const interval = (months: number, days: number, micros: number): Interval => ({
  months,
  days,
  micros,
})

type NumberedRow = {
  i: number
  iv: Interval
  in_list: (Interval | null)[]
  in_struct: { n: number; iv: Interval }
  in_map: DuckDBWasmMap<number, Interval>
  in_union: Interval | number
}

const numberedIntervals = sql<NumberedRow>`(SELECT
  i::INTEGER AS i,
  to_months(i::INTEGER) + to_days(2 * i::INTEGER) + to_microseconds(3 * i) AS iv,
  [to_days(i::INTEGER), NULL, to_months(i::INTEGER)] AS in_list,
  {'n': i::INTEGER, 'iv': to_days(i::INTEGER)} AS in_struct,
  MAP {i::INTEGER: to_days(i::INTEGER)} AS in_map,
  CASE WHEN i % 2 = 0
    THEN union_value(iv := to_days(i::INTEGER))::UNION(iv INTERVAL, n INTEGER)
    ELSE union_value(n := i::INTEGER)::UNION(iv INTERVAL, n INTEGER)
  END AS in_union
  FROM range(5000) t(i))`
const batchEdges = [0, 1, 2047, 2048, 4095, 4096, 4999]
const numbered = (i: number): NumberedRow => ({
  i,
  iv: interval(i, 2 * i, 3 * i),
  in_list: [interval(0, i, 0), null, interval(i, 0, 0)],
  in_struct: { n: i, iv: interval(0, i, 0) },
  in_map: [{ key: i, value: interval(0, i, 0) }],
  in_union: i % 2 === 0 ? interval(0, i, 0) : i,
})

test('INTERVAL reads back months, days and microseconds', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT
      INTERVAL '1 year 2 months 3 days 04:05:06.789012' AS all_parts,
      INTERVAL '1 day 2 hours' AS day_time,
      INTERVAL '-1 year -2 months -3 days -04:05:06.789012' AS negative,
      INTERVAL '-00:00:00.000001' AS negative_microsecond,
      INTERVAL 100000 HOUR + INTERVAL 4 MICROSECOND AS long_time,
      INTERVAL 0 SECOND AS zero`),
  )
  expect(r.rows).toEqual([
    {
      all_parts: interval(14, 3, 14_706_789_012),
      day_time: interval(0, 1, 7_200_000_000),
      negative: interval(-14, -3, -14_706_789_012),
      negative_microsecond: interval(0, 0, -1),
      long_time: interval(0, 0, 360_000_000_000_004),
      zero: interval(0, 0, 0),
    },
  ])
})

test('INTERVAL column rows each read their own value', async () => {
  const kysely = (await setupDb()).withTables<{
    spans: { id: number; span: Interval | null }
  }>()
  await sql`CREATE TABLE spans (id INTEGER, span INTERVAL)`.execute(kysely)
  await kysely
    .insertInto('spans')
    .values([
      { id: 1, span: sql`INTERVAL '1 month 2 days 00:00:03'` },
      { id: 2, span: null },
      { id: 3, span: sql`INTERVAL 0 SECOND` },
      { id: 4, span: sql`INTERVAL 5 MONTH` },
      { id: 5, span: sql`INTERVAL '6 days 00:00:00.000007'` },
    ])
    .execute()

  const rows = await kysely
    .selectFrom('spans')
    .select(['id', 'span'])
    .orderBy('id')
    .execute()
  expect(rows).toEqual([
    { id: 1, span: interval(1, 2, 3_000_000) },
    { id: 2, span: null },
    { id: 3, span: interval(0, 0, 0) },
    { id: 4, span: interval(5, 0, 0) },
    { id: 5, span: interval(0, 6, 7) },
  ])
})

test('INTERVAL rows stay correct past the first 2048-row batch', async () => {
  const kysely = await setupDb()

  const rows = await kysely
    .selectFrom(numberedIntervals.as('t'))
    .selectAll()
    .orderBy('i')
    .execute()
  expect(batchEdges.map((i) => rows[i])).toEqual(batchEdges.map(numbered))
  expect(rows).toEqual(Array.from({ length: 5000 }, (_, i) => numbered(i)))
})

test('INTERVAL rows stay correct when streamed', async () => {
  const kysely = await setupDb()

  const rows: NumberedRow[] = []
  for await (const row of kysely
    .selectFrom(numberedIntervals.as('t'))
    .selectAll()
    .orderBy('i')
    .stream()) {
    rows.push(row)
  }
  expect(batchEdges.map((i) => rows[i])).toEqual(batchEdges.map(numbered))
  expect(rows).toEqual(Array.from({ length: 5000 }, (_, i) => numbered(i)))
})

test('LIST of INTERVAL reads every element in every row', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT l FROM (VALUES
      (1, [INTERVAL 1 YEAR, INTERVAL 2 DAY, INTERVAL 3 MONTH]),
      (2, [INTERVAL '4 months 5 days 00:00:06', NULL, INTERVAL '00:00:00.5']),
      (3, NULL),
      (4, []),
      (5, [INTERVAL 7 DAY])
    ) t(i, l) ORDER BY i`),
  )
  expect(r.rows).toEqual([
    { l: [interval(12, 0, 0), interval(0, 2, 0), interval(3, 0, 0)] },
    { l: [interval(4, 5, 6_000_000), null, interval(0, 0, 500_000)] },
    { l: null },
    { l: [] },
    { l: [interval(0, 7, 0)] },
  ])
})

test('ARRAY of INTERVAL reads every element in every row', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT a FROM (VALUES
      (1, [INTERVAL '1 month 2 days', NULL]::INTERVAL[2]),
      (2, NULL),
      (3, [INTERVAL 3 DAY, INTERVAL '00:00:04']::INTERVAL[2])
    ) t(i, a) ORDER BY i`),
  )
  expect(r.rows).toEqual([
    { a: [interval(1, 2, 0), null] },
    { a: null },
    { a: [interval(0, 3, 0), interval(0, 0, 4_000_000)] },
  ])
})

test('STRUCT with an INTERVAL field reads the field in every row', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT s FROM (VALUES
      (1, {'n': 1, 'iv': INTERVAL '2 months 3 days 00:00:04'}),
      (2, {'n': 2, 'iv': NULL}),
      (3, NULL),
      (4, {'n': 4, 'iv': INTERVAL 7 DAY})
    ) t(i, s) ORDER BY i`),
  )
  expect(r.rows).toEqual([
    { s: { n: 1, iv: interval(2, 3, 4_000_000) } },
    { s: { n: 2, iv: null } },
    { s: null },
    { s: { n: 4, iv: interval(0, 7, 0) } },
  ])
})

test('INTERVAL reads inside a LIST of STRUCTs and a STRUCT of LISTs', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT
      [{'n': 1, 'iv': INTERVAL 1 DAY}, {'n': 2, 'iv': INTERVAL 2 MONTH}] AS structs,
      {'days': [DATE '2024-01-02'], 'ivs': [INTERVAL 1 HOUR, INTERVAL 2 DAY]} AS lists`),
  )
  expect(r.rows).toEqual([
    {
      structs: [
        { n: 1, iv: interval(0, 1, 0) },
        { n: 2, iv: interval(2, 0, 0) },
      ],
      lists: {
        days: [new Date(Date.UTC(2024, 0, 2))],
        ivs: [interval(0, 0, 3_600_000_000), interval(0, 2, 0)],
      },
    },
  ])
})

test('MAP with INTERVAL values or keys reads every entry in every row', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT by_text, by_interval FROM (VALUES
      (1, MAP {'a': INTERVAL 1 DAY, 'b': NULL},
          MAP {INTERVAL 1 DAY: 'a', INTERVAL 2 MONTH: 'b'}),
      (2, NULL, NULL),
      (3, MAP {}::MAP(VARCHAR, INTERVAL), MAP {}::MAP(INTERVAL, VARCHAR)),
      (4, MAP {'c': INTERVAL '2 months 00:00:03'},
          MAP {INTERVAL '00:00:04': 'd'})
    ) t(i, by_text, by_interval) ORDER BY i`),
  )
  expect(r.rows).toEqual([
    {
      by_text: [
        { key: 'a', value: interval(0, 1, 0) },
        { key: 'b', value: null },
      ],
      by_interval: [
        { key: interval(0, 1, 0), value: 'a' },
        { key: interval(2, 0, 0), value: 'b' },
      ],
    },
    { by_text: null, by_interval: null },
    { by_text: [], by_interval: [] },
    {
      by_text: [{ key: 'c', value: interval(2, 0, 3_000_000) }],
      by_interval: [{ key: interval(0, 0, 4_000_000), value: 'd' }],
    },
  ])

  const nested = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT
      [MAP {'a': INTERVAL 1 DAY}] AS in_list,
      MAP {'k': [INTERVAL 1 HOUR, INTERVAL 2 DAY]} AS list_values`),
  )
  expect(nested.rows).toEqual([
    {
      in_list: [[{ key: 'a', value: interval(0, 1, 0) }]],
      list_values: [
        { key: 'k', value: [interval(0, 0, 3_600_000_000), interval(0, 2, 0)] },
      ],
    },
  ])
})

test('UNION with an INTERVAL member reads the member of every row', async () => {
  const kysely = await setupDb()
  await kysely.executeQuery(
    CompiledQuery.raw(
      'CREATE TABLE choices (i INTEGER, v UNION(iv INTERVAL, n INTEGER, s VARCHAR))',
    ),
  )
  await kysely.executeQuery(
    CompiledQuery.raw(`INSERT INTO choices VALUES
      (1, INTERVAL '1 month 2 days 00:00:03'), (2, 5), (3, 'x'), (4, NULL),
      (5, INTERVAL 7 DAY)`),
  )

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw('SELECT v FROM choices ORDER BY i'),
  )
  expect(r.rows).toEqual([
    { v: interval(1, 2, 3_000_000) },
    { v: 5 },
    { v: 'x' },
    { v: null },
    { v: interval(0, 7, 0) },
  ])

  const nested = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT
      [union_value(iv := INTERVAL 1 DAY), union_value(iv := INTERVAL 2 MONTH)] AS in_list,
      {'u': union_value(iv := INTERVAL 3 DAY), 'n': 1} AS in_struct`),
  )
  expect(nested.rows).toEqual([
    {
      in_list: [interval(0, 1, 0), interval(2, 0, 0)],
      in_struct: { u: interval(0, 3, 0), n: 1 },
    },
  ])
})

test('a value beside an INTERVAL reads the same as in its own column', async () => {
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
  }
  const names = Object.keys(columns)
  const selectList = Object.entries(columns)
    .map(([name, expression]) => `${expression} AS ${name}`)
    .join(', ')
  const structWith = (iv: string) =>
    `{${names.map((name) => `'${name}': ${name}`).join(', ')}, 'iv': ${iv}}`

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT *,
      ${structWith('INTERVAL 1 DAY')} AS beside,
      [${structWith('INTERVAL 2 MONTH')}] AS listed
      FROM (SELECT ${selectList})`),
  )
  const [{ beside, listed, ...alone }] = r.rows
  expect(Object.keys(alone)).toEqual(names)
  expect(beside).toEqual({ ...alone, iv: interval(0, 1, 0) })
  expect(listed).toEqual([{ ...alone, iv: interval(2, 0, 0) }])
})

test('an empty result with a nested INTERVAL column reads no rows', async () => {
  const kysely = await setupDb()

  for (const select of [
    'SELECT [INTERVAL 1 DAY] AS v WHERE false',
    "SELECT {'a': INTERVAL 1 DAY} AS v WHERE false",
    'SELECT MAP {1: INTERVAL 1 DAY} AS v WHERE false',
    'SELECT union_value(iv := INTERVAL 1 DAY)::UNION(iv INTERVAL, n INTEGER) AS v WHERE false',
  ]) {
    const r = await kysely.executeQuery(CompiledQuery.raw(select))
    expect(r.rows, select).toEqual([])
  }
})
