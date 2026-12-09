export async function run({ createDb, check }) {
  const db = createDb()
  await db.schema
    .createTable('todo')
    .addColumn('id', 'integer', (c) => c.primaryKey())
    .addColumn('title', 'varchar', (c) => c.notNull())
    .addColumn('done', 'boolean', (c) => c.notNull().defaultTo(false))
    .execute()

  check(
    'insert with returning gives the stored rows',
    await db
      .insertInto('todo')
      .values([
        { id: 1, title: 'write' },
        { id: 2, title: 'test' },
        { id: 3, title: 'ship' },
      ])
      .returning(['id', 'title', 'done'])
      .execute(),
    [
      { id: 1, title: 'write', done: false },
      { id: 2, title: 'test', done: false },
      { id: 3, title: 'ship', done: false },
    ],
  )
  const updated = await db
    .updateTable('todo')
    .set({ done: true })
    .where('id', '=', 2)
    .executeTakeFirst()
  check('update reports one updated row', updated.numUpdatedRows, 1n)
  const deleted = await db
    .deleteFrom('todo')
    .where('id', '=', 3)
    .executeTakeFirst()
  check('delete reports one deleted row', deleted.numDeletedRows, 1n)
  check(
    'a second read shows the update and the delete',
    await db.selectFrom('todo').selectAll().orderBy('id').execute(),
    [
      { id: 1, title: 'write', done: false },
      { id: 2, title: 'test', done: true },
    ],
  )

  let rollbackError = null
  try {
    await db.transaction().execute(async (trx) => {
      await trx
        .insertInto('todo')
        .values({ id: 9, title: 'rolled back' })
        .execute()
      throw new Error('abort on purpose')
    })
  } catch (e) {
    rollbackError = e.message
  }
  check(
    'a throwing transaction rethrows its error',
    rollbackError,
    'abort on purpose',
  )
  check(
    'a throwing transaction leaves no row behind',
    await db.selectFrom('todo').select('id').where('id', '=', 9).execute(),
    [],
  )
  await db
    .transaction()
    .execute((trx) =>
      trx.insertInto('todo').values({ id: 4, title: 'committed' }).execute(),
    )
  check(
    'a finished transaction commits its row',
    await db.selectFrom('todo').select('title').where('id', '=', 4).execute(),
    [{ title: 'committed' }],
  )
}
