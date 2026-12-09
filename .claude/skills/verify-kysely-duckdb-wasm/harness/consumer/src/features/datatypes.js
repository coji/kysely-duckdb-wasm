import { datatypes as t } from '@coji/kysely-duckdb-wasm'
import { sql } from 'kysely'

export async function run({ createDb, check }) {
  const db = createDb()
  await sql`CREATE TABLE typed (
    id INTEGER, tags VARCHAR[], pos STRUCT(x INTEGER, y VARCHAR), attrs MAP(VARCHAR, VARCHAR),
    payload BLOB, flags BIT, day DATE, seen_at TIMESTAMP, seen_atz TIMESTAMPTZ,
    span INTERVAL)`.execute(db)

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
      span: sql`INTERVAL '1 year 2 months 3 days 04:05:06.789012'`,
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
  check('map() reads back as key and value entries', row.attrs, [
    { key: 'k', value: 'v' },
  ])
  check(
    'blob() keeps leading zero bytes',
    row.payload,
    new Uint8Array([0x00, 0xaa, 0xff]),
  )
  check(
    'bit() reads back as DuckDB BIT bytes',
    row.flags,
    new Uint8Array([4, 0xf5]),
  )
  check(
    'a BIT column reads as a bit string through VARCHAR',
    await db
      .selectFrom('typed')
      .select(sql`flags::VARCHAR`.as('flags'))
      .execute(),
    [{ flags: '0101' }],
  )
  check(
    'blob() bytes that look like a bit pattern stay bytes',
    await db.selectNoFrom(t.blob([0x15, 0x00]).as('b')).execute(),
    [{ b: new Uint8Array([0x15, 0x00]) }],
  )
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
    'a list of timestamps reads back as Dates',
    (await sql`SELECT list_value(seen_at, seen_at) AS l FROM typed`.execute(db))
      .rows,
    [
      {
        l: [
          new Date(Date.UTC(2024, 1, 29, 12, 34, 56, 789)),
          new Date(Date.UTC(2024, 1, 29, 12, 34, 56, 789)),
        ],
      },
    ],
  )
  check('an INTERVAL column reads back months, days and micros', row.span, {
    months: 14,
    days: 3,
    micros: 14706789012,
  })
  check(
    'INTERVALs inside a list and a map read back every element',
    (
      await sql`SELECT list_value(span, INTERVAL 2 DAY, INTERVAL 3 MONTH) AS l,
        MAP {'k': span} AS m FROM typed`.execute(db)
    ).rows,
    [
      {
        l: [
          { months: 14, days: 3, micros: 14706789012 },
          { months: 0, days: 2, micros: 0 },
          { months: 3, days: 0, micros: 0 },
        ],
        m: [{ key: 'k', value: { months: 14, days: 3, micros: 14706789012 } }],
      },
    ],
  )
  check(
    'BIGINT, HUGEINT, DECIMAL and TIME read back as exact values',
    (
      await sql`SELECT 9007199254740993::BIGINT AS big,
        170141183460469231731687303715884105727::HUGEINT AS huge,
        (-12345.678)::DECIMAL(18, 3) AS dec, 42::DECIMAL(10, 0) AS dec0,
        TIME '12:34:56.789' AS t`.execute(db)
    ).rows,
    [
      {
        big: 9007199254740993n,
        huge: 170141183460469231731687303715884105727n,
        dec: -12345.678,
        dec0: 42n,
        t: '12:34:56.789',
      },
    ],
  )
  await sql`CREATE TABLE counters (n BIGINT)`.execute(db)
  await db.insertInto('counters').values({ n: 9007199254740993n }).execute()
  check(
    'a bigint parameter writes, filters and adds as an integer',
    await db
      .selectFrom('counters')
      .select(sql`n + ${1n}`.as('next'))
      .where('n', '=', 9007199254740993n)
      .execute(),
    [{ next: 9007199254740994n }],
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
