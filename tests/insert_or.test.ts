import { CompiledQuery } from 'kysely'
import { expect, test } from 'vitest'
import { setupDb } from './test_common'

test('orIgnore and orReplace compile to INSERT OR IGNORE and INSERT OR REPLACE', async () => {
  const kysely = await setupDb()
  await kysely.executeQuery(
    CompiledQuery.raw('CREATE TABLE kv (k INTEGER PRIMARY KEY, v VARCHAR)'),
  )
  const db = kysely.withTables<{ kv: { k: number; v: string } }>()
  await db.insertInto('kv').values({ k: 1, v: 'a' }).execute()

  await db.insertInto('kv').orIgnore().values({ k: 1, v: 'ignored' }).execute()
  expect(await db.selectFrom('kv').selectAll().execute()).toEqual([
    { k: 1, v: 'a' },
  ])

  await db
    .insertInto('kv')
    .orReplace()
    .values({ k: 1, v: 'replaced' })
    .execute()
  expect(await db.selectFrom('kv').selectAll().execute()).toEqual([
    { k: 1, v: 'replaced' },
  ])
})

test('replaceInto compiles to INSERT OR REPLACE', async () => {
  const kysely = await setupDb()
  await kysely.executeQuery(
    CompiledQuery.raw('CREATE TABLE kv (k INTEGER PRIMARY KEY, v VARCHAR)'),
  )
  const db = kysely.withTables<{ kv: { k: number; v: string } }>()
  await db.insertInto('kv').values({ k: 1, v: 'a' }).execute()

  await db.replaceInto('kv').values({ k: 1, v: 'replaced' }).execute()
  expect(await db.selectFrom('kv').selectAll().execute()).toEqual([
    { k: 1, v: 'replaced' },
  ])
})

test('orReplace and replaceInto update an indexed column', async () => {
  const kysely = await setupDb()
  await kysely.executeQuery(
    CompiledQuery.raw(
      'CREATE TABLE kv (k INTEGER PRIMARY KEY, v VARCHAR, w VARCHAR)',
    ),
  )
  await kysely.executeQuery(CompiledQuery.raw('CREATE INDEX kv_v ON kv (v)'))
  const db = kysely.withTables<{
    kv: { k: number; v: string; w: string | null }
  }>()
  await db.insertInto('kv').values({ k: 1, v: 'a', w: 'x' }).execute()

  await db.insertInto('kv').orReplace().values({ k: 1, v: 'b' }).execute()
  expect(await db.selectFrom('kv').selectAll().execute()).toEqual([
    { k: 1, v: 'b', w: 'x' },
  ])

  const returned = await db
    .replaceInto('kv')
    .values([
      { k: 1, v: 'c' },
      { k: 2, v: 'd' },
    ])
    .returning(['k', 'v'])
    .execute()
  expect(returned).toEqual([
    { k: 1, v: 'c' },
    { k: 2, v: 'd' },
  ])
  expect(await db.selectFrom('kv').selectAll().orderBy('k').execute()).toEqual([
    { k: 1, v: 'c', w: 'x' },
    { k: 2, v: 'd', w: null },
  ])
})

test('a replace without a column list throws instead of losing updates', async () => {
  const kysely = await setupDb()
  const db = kysely.withTables<{ kv: { k: number; v: string } }>()

  const fromSelect = db.selectFrom('kv').selectAll()
  expect(() => db.replaceInto('kv').expression(fromSelect).compile()).toThrow(
    /need a column list/,
  )
  expect(() =>
    db.insertInto('kv').orReplace().expression(fromSelect).compile(),
  ).toThrow(/need a column list/)
  expect(
    db.replaceInto('kv').columns(['k', 'v']).expression(fromSelect).compile()
      .sql,
  ).toContain('on conflict do update set')
})

test('a multi-row replace sets a column one row leaves out to its default', async () => {
  const kysely = await setupDb()
  await kysely.executeQuery(
    CompiledQuery.raw(
      "CREATE TABLE kv (k INTEGER PRIMARY KEY, v VARCHAR, w VARCHAR DEFAULT 'DEF')",
    ),
  )
  const db = kysely.withTables<{
    kv: { k: number; v: string; w: string | null }
  }>()
  await db.insertInto('kv').values({ k: 1, v: 'a', w: 'x' }).execute()

  await db
    .replaceInto('kv')
    .values([
      { k: 1, v: 'b' },
      { k: 2, v: 'c', w: 'z' },
    ])
    .execute()
  expect(await db.selectFrom('kv').selectAll().orderBy('k').execute()).toEqual([
    { k: 1, v: 'b', w: 'DEF' },
    { k: 2, v: 'c', w: 'z' },
  ])
})
