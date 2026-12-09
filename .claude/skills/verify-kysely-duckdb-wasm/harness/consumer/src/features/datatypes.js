import { datatypes as t } from '@coji/kysely-duckdb-wasm'
import { sql } from 'kysely'

export async function run({ createDb, check }) {
  const db = createDb()
  await sql`CREATE TABLE typed (
    id INTEGER, tags VARCHAR[], pos STRUCT(x INTEGER, y VARCHAR), attrs MAP(VARCHAR, VARCHAR),
    payload BLOB, flags BIT, day DATE, seen_at TIMESTAMP, seen_atz TIMESTAMPTZ)`.execute(
    db,
  )

  const inserted = await db
    .insertInto('typed')
    .values({
      id: 1,
      tags: t.list(['a', 'b']),
      pos: t.struct({ x: 1, y: 'p' }),
      attrs: t.map([['k', 'v']]),
      payload: t.blob([0x00, 0xaa, 0xff]),
      flags: t.bit('0101'),
      day: t.date(new Date(Date.UTC(2024, 1, 29))),
      seen_at: t.timestamp('2024-02-29 12:34:56.789'),
      seen_atz: t.timestamptz('2024-02-29 12:34:56.789+09:00'),
    })
    .executeTakeFirst()
  check(
    'insert with every helper stores one row',
    inserted.numInsertedOrUpdatedRows,
    1n,
  )

  const row = await db
    .selectFrom('typed')
    .selectAll()
    .where('id', '=', 1)
    .executeTakeFirstOrThrow()
  check('list() reads back as an array', row.tags, ['a', 'b'])
  check('struct() reads back as an object', row.pos, { x: 1, y: 'p' })
  check('map() reads back as a key=value string', row.attrs, '{k=v}')
  check(
    'blob() keeps leading zero bytes',
    row.payload,
    new Uint8Array([0x00, 0xaa, 0xff]),
  )
  check('bit() reads back as a bit string', row.flags, '0101')
  check(
    'date() reads back as a UTC midnight Date',
    row.day,
    new Date(Date.UTC(2024, 1, 29)),
  )
  check(
    'timestamp() reads back as a Date',
    row.seen_at,
    new Date(Date.UTC(2024, 1, 29, 12, 34, 56, 789)),
  )
  check(
    'timestamptz() converts the offset to UTC',
    row.seen_atz,
    new Date(Date.UTC(2024, 1, 29, 3, 34, 56, 789)),
  )
  check(
    'a struct field works in where',
    await db
      .selectFrom('typed')
      .select('id')
      .where(sql`pos.y`, '=', 'p')
      .execute(),
    [{ id: 1 }],
  )
}
