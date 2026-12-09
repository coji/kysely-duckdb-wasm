import { CompiledQuery, sql } from 'kysely'
import { expect, test } from 'vitest'
import { setupDb } from './test_common'

const setup = async () => {
  const kysely = await setupDb()
  await kysely.executeQuery(
    CompiledQuery.raw('CREATE TABLE items (id INTEGER, name VARCHAR)'),
  )
  await kysely.executeQuery(
    CompiledQuery.raw("INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c')"),
  )
  return kysely.withTables<{ items: { id: number; name: string } }>()
}

test('a SELECT with one column named like a row count returns its rows', async () => {
  const db = await setup()

  for (const name of ['count', 'Count', 'changes', 'rows_affected'] as const) {
    const rows = await db
      .selectFrom('items')
      .select((eb) => eb.fn.countAll<bigint>().as(name))
      .execute()
    expect(rows, name).toEqual([{ [name]: 3n }])
  }
  const raw = await sql<{
    count: bigint
  }>`SELECT count(*) AS count FROM items`.execute(db)
  expect(raw.rows).toEqual([{ count: 3n }])
})

test('INSERT, UPDATE and DELETE without RETURNING report affected rows', async () => {
  const db = await setup()

  const inserted = await db
    .insertInto('items')
    .values([
      { id: 4, name: 'd' },
      { id: 5, name: 'e' },
    ])
    .executeTakeFirst()
  expect(inserted.numInsertedOrUpdatedRows).toBe(2n)

  const updated = await db
    .updateTable('items')
    .set({ name: 'z' })
    .where('id', '>', 3)
    .executeTakeFirst()
  expect(updated.numUpdatedRows).toBe(2n)

  const deleted = await db
    .deleteFrom('items')
    .where('id', '<', 3)
    .executeTakeFirst()
  expect(deleted.numDeletedRows).toBe(2n)

  const raw = await sql`DELETE FROM items WHERE id = 3`.execute(db)
  expect(raw.numAffectedRows).toBe(1n)
  expect(raw.rows).toEqual([])
})

test('DML with RETURNING returns its rows', async () => {
  const db = await setup()

  const rows = await db
    .deleteFrom('items')
    .where('id', '=', 1)
    .returning(['id', 'name'])
    .execute()
  expect(rows).toEqual([{ id: 1, name: 'a' }])
})
