import { CompiledQuery, sql } from 'kysely'
import { expect, test } from 'vitest'
import * as types from '../src/helper/datatypes'
import { setupDb } from './test_common'

test('select from json file', async () => {
  const kysely = await setupDb()
  const results = await kysely
    .selectFrom('person')
    .select(['first_name'])
    .execute()
  expect(results).toEqual([{ first_name: 'foo' }])

  const results2 = await kysely
    .selectFrom('person')
    .select(['gender'])
    .execute()
  expect(results2).toEqual([{ gender: 'man' }])
})

test('select from table', async () => {
  const kysely = await setupDb()

  const results = await kysely.selectFrom('t1').selectAll().execute()
  expect(results).toEqual([{ a: 1, b: 2 }])
})

test('select complex data types', async () => {
  const kysely = await setupDb()

  const results = await kysely.selectFrom('t2').selectAll().execute()
  expect(results.length).toBe(1)
  const row = results[0]
  expect(row.int_list).toEqual([1, 2, 3])
  expect(row.string_list).toEqual(['a', 'b', 'c'])
  expect(row.m).toEqual('{a=text, b=text}')
  expect(row.st).toEqual({ x: 1, y: 'a' })
  expect(row.bs).toEqual(new Uint8Array([2, 0xd5]))
  expect(row.bl).toEqual(new Uint8Array([0xaa]))
  expect(row.bool).toEqual(true)
  expect(row.dt).toEqual(new Date(Date.UTC(1992, 8, 20)))
  expect(row.ts).toEqual(new Date(Date.UTC(1992, 8, 20, 11, 30, 0, 123)))
  expect(row.enm).toEqual('sad')
  expect(row.delta).toEqual({ months: 12, days: 0, micros: 0 })
})

test('select complex data types with where', async () => {
  const kysely = await setupDb()

  const results = await kysely
    .selectFrom('t2')
    .selectAll()
    .where('bs', '=', types.bit('010101'))
    .where('bl', '=', types.blob(new Uint8Array([0xaa])))
    .where('bool', '=', true)
    .where('dt', '=', types.date(new Date(Date.UTC(1992, 8, 20))))
    .where('int_list', '=', types.list([1, 2, 3]))
    .where('string_list', '=', types.list(['a', 'b', 'c']))
    .where('st', '=', types.struct({ x: sql.val(1), y: sql.val('a') }))
    .where(
      'ts',
      '=',
      types.timestamp(new Date(Date.UTC(1992, 8, 20, 11, 30, 0, 123))),
    )
    .where('tsz', '=', types.timestamptz('1992-09-20 11:30:00.123+03:00'))
    .execute()
  expect(results.length).toBe(1)
})

test('select struct with plain values in where', async () => {
  const kysely = await setupDb()

  const results = await kysely
    .selectFrom('t2')
    .selectAll()
    .where('st', '=', types.struct({ x: 1, y: 'a' }))
    .execute()
  expect(results.length).toBe(1)
})

test('BLOB helper accepts number[]', async () => {
  const kysely = await setupDb()

  const results = await kysely
    .selectFrom('t2')
    .select(['bl'])
    .where('bl', '=', types.blob([0xaa]))
    .execute()

  expect(results.length).toBe(1)
  expect(results[0].bl).toEqual(new Uint8Array([0xaa]))
  const firstByte: number = results[0].bl[0]
  expect(firstByte).toBe(0xaa)
})

test('BIT reads back as raw bytes and as a string through VARCHAR', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(
      "SELECT '0101'::BIT AS raw, '0101'::BIT::VARCHAR AS text, '101010101'::BIT::VARCHAR AS long;",
    ),
  )
  expect(r.rows[0]['raw']).toEqual(new Uint8Array([4, 0xf5]))
  expect(r.rows[0]['text']).toEqual('0101')
  expect(r.rows[0]['long']).toEqual('101010101')
})

test('BLOB literal conversion returns Uint8Array', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw("SELECT '\\xAA\\xBB\\xCC'::BLOB AS b;"),
  )
  expect(r.rows.length).toBe(1)
  expect(r.rows[0]['b']).toEqual(new Uint8Array([0xaa, 0xbb, 0xcc]))
})

test('BLOB bytes are never read as BIT', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw("SELECT '\\x15\\x00'::BLOB AS b;"),
  )
  expect(r.rows[0]['b']).toEqual(new Uint8Array([0x15, 0x00]))
})

test('BLOB leading zero bytes preserved', async () => {
  const kysely = await setupDb()

  const r1 = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw("SELECT '\\x00'::BLOB AS b;"),
  )
  expect(r1.rows.length).toBe(1)
  expect(r1.rows[0]['b']).toEqual(new Uint8Array([0x00]))

  const r2 = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw("SELECT '\\x00\\x0A'::BLOB AS b;"),
  )
  expect(r2.rows.length).toBe(1)
  expect(r2.rows[0]['b']).toEqual(new Uint8Array([0x00, 0x0a]))
})

test('MAP literal conversion formats as key=value pairs', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw("SELECT map {'x': 'y', 'z': 'w'} AS m;"),
  )
  expect(r.rows.length).toBe(1)
  expect(r.rows[0]['m']).toEqual('{x=y, z=w}')
})

test('TIMESTAMP microseconds are truncated to milliseconds', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw("SELECT TIMESTAMP '1970-01-01 00:00:00.001234' AS t;"),
  )
  expect(r.rows.length).toBe(1)
  expect(r.rows[0]['t']).toEqual(new Date(Date.UTC(1970, 0, 1, 0, 0, 0, 1)))
})

test('TIMESTAMPTZ with offset converts to UTC', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(
      "SELECT TIMESTAMPTZ '1992-09-20 11:30:00.123+03:00' AS t;",
    ),
  )
  expect(r.rows.length).toBe(1)
  expect(r.rows[0]['t']).toEqual(new Date(Date.UTC(1992, 8, 20, 8, 30, 0, 123)))
})

test('LIST elements convert like top-level values', async () => {
  const kysely = await setupDb()

  const r = await kysely.executeQuery<Record<string, unknown>>(
    CompiledQuery.raw(`SELECT
      [TIMESTAMP '2024-01-02 03:04:05.678'] AS ts,
      [DATE '2024-01-02'] AS dt,
      ['\\x15\\x00'::BLOB] AS bl,
      [{'a': 1, 'b': 'x'}] AS st,
      [INTERVAL 1 YEAR] AS iv,
      [[1, 2], [3]] AS nested,
      {'l': [DATE '2024-01-02']} AS st_list,
      [DATE '2024-01-02', NULL]::DATE[2] AS fixed`),
  )
  const row = r.rows[0]
  expect(row['ts']).toEqual([new Date(Date.UTC(2024, 0, 2, 3, 4, 5, 678))])
  expect(row['dt']).toEqual([new Date(Date.UTC(2024, 0, 2))])
  expect(row['bl']).toEqual([new Uint8Array([0x15, 0x00])])
  expect(row['st']).toEqual([{ a: 1, b: 'x' }])
  expect(row['iv']).toEqual([{ months: 12, days: 0, micros: 0 }])
  expect(row['nested']).toEqual([[1, 2], [3]])
  expect(row['st_list']).toEqual({ l: [new Date(Date.UTC(2024, 0, 2))] })
  expect(row['fixed']).toEqual([new Date(Date.UTC(2024, 0, 2)), null])
})
