import { sql } from 'kysely'

export async function run({ createDb, check }) {
  const db = createDb()
  await sql`CREATE TABLE inventory (sku VARCHAR PRIMARY KEY, qty INTEGER NOT NULL, note VARCHAR)`.execute(
    db,
  )
  await sql`CREATE VIEW low_stock AS SELECT sku FROM inventory WHERE qty < 5`.execute(
    db,
  )

  const schemas = await db.introspection.getSchemas()
  check(
    'getSchemas lists main',
    schemas.some((s) => s.name === 'main'),
    true,
  )

  const tables = await db.introspection.getTables()
  const inventory = tables.find((x) => x.name === 'inventory')
  const lowStock = tables.find((x) => x.name === 'low_stock')
  check('getTables reports the table as not a view', inventory?.isView, false)
  check(
    'getTables lists the table columns in order',
    inventory?.columns.map((c) => c.name),
    ['sku', 'qty', 'note'],
  )
  check(
    'getTables reports nullability',
    inventory?.columns.map((c) => [c.name, c.isNullable]),
    [
      ['sku', false],
      ['qty', false],
      ['note', true],
    ],
  )
  check('getTables reports the view as a view', lowStock?.isView, true)
}
