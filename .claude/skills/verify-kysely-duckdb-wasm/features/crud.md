# CRUD and transactions

A user creates a table with Kysely's schema builder, then inserts, updates and deletes rows, and groups writes in transactions that commit or roll back. Each write must be visible to the next read, and a failed transaction must leave nothing behind.

## Sub-features

- `crud-create` creates a table with `db.schema.createTable`.
- `crud-insert-returning` inserts several rows and gets them back with `returning`.
- `crud-update` updates one row and reports `numUpdatedRows`.
- `crud-delete` deletes one row and reports `numDeletedRows`.
- `crud-rollback` rolls back a transaction whose callback throws, and rethrows the error.
- `crud-commit` commits a transaction whose callback returns.

## How to get to it (user POV)

- `db.schema.createTable(...).execute()`.
- `db.insertInto(...).values([...]).returning([...]).execute()`.
- `db.updateTable(...).set(...).where(...).executeTakeFirst()` and `db.deleteFrom(...).where(...).executeTakeFirst()`.
- `db.transaction().execute(async (trx) => ...)`.

## Driving it with verify.mjs

Preconditions:

- A healthy run from `verify.mjs launch`.
- The journey creates the `todo` table in its own empty database.

- **Insert.** Run `verify.mjs drive --run-id <id> crud`. The check `insert with returning gives the stored rows` shows 3 rows with `done: false` from the column default.
- **Update and delete.** The same run. `numUpdatedRows` and `numDeletedRows` both read `"1n"`.
- **Second read.** The same run. The check `a second read shows the update and the delete` shows row 2 with `done: true` and no row 3.
- **Rollback.** The same run. The error `abort on purpose` reaches the caller, and a select for id 9 returns `[]`.
- **Commit.** The same run. A select for id 4 returns `committed`.
- **Proof.** `verify-artifacts/<id>/crud/result.json` has `status: pass` and 7 checks.

## Gotchas

- Row counts come back as BigInt. Compare with `1n`, not `1`.
- A rollback proof needs the follow-up select. The thrown error alone does not show that the row is gone.
