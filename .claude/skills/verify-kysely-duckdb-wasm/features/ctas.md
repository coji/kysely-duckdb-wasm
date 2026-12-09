# Create tables from queries

`KyselyDuckDbExtension` is a `Kysely` subclass. Its `createTablesAsSelect` method runs `CREATE TABLE <name> AS (<query>)` for each entry, so a user can save query results as new tables and keep querying them with types.

## Sub-features

- `ctas-create` creates one table per entry from a select query.
- `ctas-snapshot` keeps the rows from creation time. Later writes to the source do not change the new table.
- `ctas-reject` throws on a table name outside `^[A-Za-z_][A-Za-z0-9_]*$` and creates no table, even for valid names in the same call.

## How to get to it (user POV)

- `import { DuckDbDialect, KyselyDuckDbExtension } from '@coji/kysely-duckdb-wasm'`.
- `const db = new KyselyDuckDbExtension({ dialect })`.
- `const db2 = await db.createTablesAsSelect({ adults: db.selectFrom('person')... })`.

## Driving it with verify.mjs

Preconditions:

- A healthy run from `verify.mjs launch`.
- The journey creates and fills the `person` table itself.

- **Create.** Run `verify.mjs drive --run-id <id> ctas`. The check `the first new table holds the query result` lists Alice and Carol, and `names` holds 3 rows.
- **Snapshot.** The same run. After inserting Dan into `person`, `adults` still holds 2 rows.
- **Reject.** The same run. A call with `later` and `bad-name` throws `Invalid table name`, and `getTables()` lists only `adults`, `names` and `person`, so `later` was not created.
- **Proof.** `verify-artifacts/<id>/ctas/result.json` has `status: pass` and 6 checks.

## Gotchas

- `createTablesAsSelect` returns the same instance with a wider type. Query the new tables through the returned value to get their types.
- The class is marked `@alpha` in its doc comment.
