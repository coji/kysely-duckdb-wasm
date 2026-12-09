import { CompiledQuery, sql } from 'kysely'
import { expect, expectTypeOf, test } from 'vitest'
import type { DuckDBWasmDataTypes } from '../src'
import { setupDb } from './test_common'

test('64-bit and 128-bit integers read back as exact bigint', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT
      9007199254740993::BIGINT AS big,
      18446744073709551615::UBIGINT AS ubig,
      (-170141183460469231731687303715884105727)::HUGEINT AS huge_min,
      170141183460469231731687303715884105727::HUGEINT AS huge_max,
      42::DECIMAL(10, 0) AS d0`),
  )
  expect(r.rows[0]).toEqual({
    big: 9007199254740993n,
    ubig: 18446744073709551615n,
    huge_min: -170141183460469231731687303715884105727n,
    huge_max: 170141183460469231731687303715884105727n,
    d0: 42n,
  })
})

test('DECIMAL with a scale reads back as a number', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT
      123.4::DECIMAL(4, 1) AS d4,
      (-12345.678)::DECIMAL(18, 3) AS d18,
      12345678901234567890.1234567890::DECIMAL(38, 10) AS d38,
      (-0.01)::DECIMAL(5, 2) AS small_neg,
      [1.5, 2.5, NULL] AS list`),
  )
  expect(r.rows[0]).toEqual({
    d4: 123.4,
    d18: -12345.678,
    d38: Number('12345678901234567890.1234567890'),
    small_neg: -0.01,
    list: [1.5, 2.5, null],
  })
})

test('TIME reads back as the same text DuckDB prints', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<{ t: unknown; s: string }>(
    CompiledQuery.raw(`SELECT t, t::VARCHAR AS s FROM (VALUES
      (TIME '00:00:00'), (TIME '12:34:56.789012'), (TIME '12:34:56.789'),
      (TIME '23:59:59.999999'), (TIME '08:05:03.5')) v(t)`),
  )
  for (const row of r.rows) expect(row.t).toBe(row.s)
})

test('integer, DECIMAL and TIME types match the values read back', () => {
  expectTypeOf<DuckDBWasmDataTypes['BIGINT']>().toEqualTypeOf<bigint>()
  expectTypeOf<DuckDBWasmDataTypes['UBIGINT']>().toEqualTypeOf<bigint>()
  expectTypeOf<DuckDBWasmDataTypes['HUGEINT']>().toEqualTypeOf<bigint>()
  expectTypeOf<DuckDBWasmDataTypes['DECIMAL']>().toEqualTypeOf<
    number | bigint
  >()
  expectTypeOf<DuckDBWasmDataTypes['TIME']>().toEqualTypeOf<string>()
})

test('bigint parameters write and filter BIGINT and HUGEINT columns', async () => {
  const kysely = await setupDb()
  await kysely.executeQuery(
    CompiledQuery.raw('CREATE TABLE big (b BIGINT, h HUGEINT);'),
  )
  const db = kysely.withTables<{
    big: { b: DuckDBWasmDataTypes['BIGINT']; h: DuckDBWasmDataTypes['HUGEINT'] }
  }>()

  await db
    .insertInto('big')
    .values({
      b: 9007199254740993n,
      h: -170141183460469231731687303715884105727n,
    })
    .execute()
  const rows = await db
    .selectFrom('big')
    .selectAll()
    .where('b', '=', 9007199254740993n)
    .execute()
  expect(rows).toEqual([
    { b: 9007199254740993n, h: -170141183460469231731687303715884105727n },
  ])

  const streamed = []
  for await (const row of db
    .selectFrom('big')
    .select('b')
    .where('h', '<', 0n)
    .stream()) {
    streamed.push(row)
  }
  expect(streamed).toEqual([{ b: 9007199254740993n }])
})

test('a bigint parameter is an integer inside expressions', async () => {
  const kysely = await setupDb()

  const r = await sql<{ sum: bigint; type: string }>`SELECT
    ${9007199254740993n} + 1 AS sum, typeof(${9007199254740993n}) AS type`.execute(
    kysely,
  )
  expect(r.rows).toEqual([{ sum: 9007199254740994n, type: 'BIGINT' }])
})

test('a negative bigint inside sql`` keeps the rest of the line', async () => {
  const kysely = await setupDb()
  await kysely.executeQuery(
    CompiledQuery.raw('CREATE TABLE b (id INTEGER, n BIGINT);'),
  )
  await kysely.executeQuery(
    CompiledQuery.raw('INSERT INTO b VALUES (1, 10), (2, 10);'),
  )

  const r = await sql<{
    id: number
  }>`SELECT id FROM b WHERE n-${-5n} > 0 AND id = 2`.execute(kysely)
  expect(r.rows).toEqual([{ id: 2 }])
})

test('a bigint keeps its integer type at the edges of each range', async () => {
  const kysely = await setupDb()

  const r = await sql<Record<string, unknown>>`SELECT
    ${2147483647n} + ${1n} AS past_int32,
    ${-9223372036854775808n} AS bigint_min,
    typeof(${-9223372036854775808n}) AS bigint_min_type,
    ${-(2n ** 127n)} AS hugeint_min,
    typeof(${2n ** 127n - 1n}) AS hugeint_max_type,
    ${-5n}::VARCHAR AS negative_text`.execute(kysely)
  expect(r.rows).toEqual([
    {
      past_int32: 2147483648n,
      bigint_min: -9223372036854775808n,
      bigint_min_type: 'BIGINT',
      hugeint_min: -(2n ** 127n),
      hugeint_max_type: 'HUGEINT',
      negative_text: '-5',
    },
  ])
})

test('a bigint outside HUGEINT throws instead of changing type', async () => {
  const kysely = await setupDb()

  expect(() => sql`SELECT ${2n ** 127n}`.compile(kysely)).toThrow(RangeError)
  expect(() => sql`SELECT ${-(2n ** 127n) - 1n}`.compile(kysely)).toThrow(
    RangeError,
  )
})

test('a bigint that cannot be inlined fails with a clear error', async () => {
  const kysely = await setupDb()

  await expect(
    kysely.executeQuery(CompiledQuery.raw('SELECT ? AS v', [5n])),
  ).rejects.toThrow(/bigint parameter/)
  await expect(sql`SELECT ${[1n, 2n]} AS v`.execute(kysely)).rejects.toThrow(
    /bigint parameter/,
  )
  await expect(sql`SELECT ${{ a: 1n }} AS v`.execute(kysely)).rejects.toThrow(
    /bigint parameter/,
  )
  const listed = await sql<{
    v: bigint[]
  }>`SELECT [${sql.join([9007199254740993n, -2n])}] AS v`.execute(kysely)
  expect(listed.rows).toEqual([{ v: [9007199254740993n, -2n] }])
})
