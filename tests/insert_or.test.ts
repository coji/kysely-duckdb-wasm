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
