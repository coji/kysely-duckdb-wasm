import { DuckDbDialect, KyselyDuckDbExtension } from '@coji/kysely-duckdb-wasm'
import { sql } from 'kysely'

export async function run({ duck, check }) {
  const db = new KyselyDuckDbExtension({
    dialect: new DuckDbDialect({ database: duck, tableMappings: {} }),
  })
  await sql`CREATE TABLE person (id INTEGER, name VARCHAR, age INTEGER)`.execute(
    db,
  )
  await db
    .insertInto('person')
    .values([
      { id: 1, name: 'Alice', age: 30 },
      { id: 2, name: 'Bob', age: 12 },
      { id: 3, name: 'Carol', age: 45 },
    ])
    .execute()

  const db2 = await db.createTablesAsSelect({
    adults: db
      .selectFrom('person')
      .select(['id', 'name'])
      .where('age', '>=', 18),
    names: db.selectFrom('person').select('name'),
  })
  check('createTablesAsSelect returns the same instance', db2 === db, true)
  check(
    'the first new table holds the query result',
    await db2.selectFrom('adults').selectAll().orderBy('id').execute(),
    [
      { id: 1, name: 'Alice' },
      { id: 3, name: 'Carol' },
    ],
  )
  check(
    'the second new table holds its rows',
    (await db2.selectFrom('names').selectAll().execute()).length,
    3,
  )
  await db
    .insertInto('person')
    .values({ id: 4, name: 'Dan', age: 50 })
    .execute()
  check(
    'a new table is a snapshot, not a view',
    (await db2.selectFrom('adults').selectAll().execute()).length,
    2,
  )

  let error = null
  try {
    await db.createTablesAsSelect({
      later: db.selectFrom('person').select('id'),
      'bad-name': db.selectFrom('person').select('id'),
    })
  } catch (e) {
    error = e.message
  }
  check(
    'an invalid table name throws',
    /Invalid table name: bad-name/.test(String(error)),
    true,
  )
  const tables = (await db.introspection.getTables()).map((t) => t.name).sort()
  check(
    'an invalid name creates no table, even a valid one before it',
    tables,
    ['adults', 'names', 'person'],
  )
}
