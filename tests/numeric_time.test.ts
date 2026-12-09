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
