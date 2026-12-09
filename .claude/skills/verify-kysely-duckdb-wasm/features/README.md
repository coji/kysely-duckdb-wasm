# kysely-duckdb-wasm verification map

This directory is the maintained source for verifying what a user of `@coji/kysely-duckdb-wasm` can do. Read this index first, then use the matching feature file as the recipe. The harness and its commands are in `../SKILL.md`.

## Baseline preconditions

- `pnpm install` has run in the repo, and `pnpm exec playwright install chromium` has run once on this machine.
- A run is launched with `verify.mjs launch`, and `verify.mjs doctor --run-id <id>` reports `healthy: true`.
- Every feature page boots its own empty in-memory DuckDB. No feature depends on another feature's data.

## Driving conventions

- Drive only through `verify.mjs drive --run-id <id> <feature>`. It opens `/?feature=<feature>` in headless Chromium.
- Journeys import only `@coji/kysely-duckdb-wasm`, `kysely` and `@duckdb/duckdb-wasm`, as an application would.
- The DuckDB boot code in `consumer/src/main.js` follows the README usage section. If the README changes, change it there too.

## Proof and skip reporting

- Proof is `verify-artifacts/<run-id>/<feature>/result.json` with `status: pass`, plus `screenshot.png` and `console.log` beside it.
- Each check records the actual value the user would see and the expected value.
- A feature that was not driven is reported as not verified. Never cite one feature's pass for another.

## Feature entry contract

Each feature file starts with an H1 title and one paragraph on the user-visible behavior, then four H2 sections in this order: `Sub-features`, `How to get to it (user POV)`, `Driving it with verify.mjs`, `Gotchas`.

## Features

- [Table mappings](./table-mappings.md) covers querying registered JSON and CSV files as Kysely tables, with filters, aliases and joins.
- [CRUD and transactions](./crud.md) covers schema creation, insert with returning, update, delete, and transaction commit and rollback.
- [DuckDB datatypes](./datatypes.md) covers the `datatypes` helpers for lists, structs, maps, blobs, bits, dates and timestamps, and how each reads back, plus BIGINT, HUGEINT, DECIMAL, TIME and INTERVAL values.
- [Introspection](./introspection.md) covers `db.introspection` listing schemas, tables, columns, nullability and views.
- [Create tables from queries](./ctas.md) covers `KyselyDuckDbExtension.createTablesAsSelect`, snapshot semantics and name validation.
