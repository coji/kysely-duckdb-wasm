# Introspection

A user calls `db.introspection` to list schemas and tables, for example to generate types or show a schema browser. The dialect reports each table's columns in order with nullability, and tells views apart from tables.

## Sub-features

- `in-schemas` lists `main` from `getSchemas()`.
- `in-tables` lists a table with its columns in declaration order from `getTables()`.
- `in-nullable` reports `NOT NULL` and primary-key columns as not nullable.
- `in-views` reports a view with `isView: true` and a table with `isView: false`.

## How to get to it (user POV)

- `await db.introspection.getSchemas()`.
- `await db.introspection.getTables()`.

## Driving it with verify.mjs

Preconditions:

- A healthy run from `verify.mjs launch`.
- The journey creates the `inventory` table and the `low_stock` view itself.

- **Schemas.** Run `verify.mjs drive --run-id <id> introspection`. The check `getSchemas lists main` is `true`.
- **Columns.** The same run. The column check lists `sku`, `qty`, `note` in that order.
- **Nullability.** The same run. `sku` and `qty` are not nullable, and `note` is nullable.
- **Views.** The same run. `low_stock` has `isView: true`, and `inventory` has `isView: false`.
- **Proof.** `verify-artifacts/<id>/introspection/result.json` has `status: pass` and 5 checks.

## Gotchas

- `KyselyDuckDbExtension.createTablesAsSelect` exists in `src/extension.ts` but `src/index.ts` does not export it, so users cannot import it. It has no entry in this map. If it becomes public, add a feature file for it.
