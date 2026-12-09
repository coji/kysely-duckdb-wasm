# Table mappings

Table mappings let a user name an external data source, such as a JSON or CSV file registered with DuckDB, and query it through Kysely as if it were a table. The user sets `tableMappings` on `DuckDbDialect`, and every `selectFrom`, alias and join on that name reads the file.

## Sub-features

- `tm-select` reads every row of a JSON-mapped table.
- `tm-where` filters a mapped table.
- `tm-alias` resolves `selectFrom('person as p')` on a mapped name.
- `tm-join` joins a JSON-mapped table to a CSV-mapped table.

## How to get to it (user POV)

- Register a file with `duck.registerFileText(name, text)` or another DuckDB register call.
- Pass `tableMappings: { person: "read_json('people.json', ...)" }` to `new DuckDbDialect(...)`.
- Query the mapped name with `db.selectFrom('person')`.

## Driving it with verify.mjs

Preconditions:

- A healthy run from `verify.mjs launch`.
- The journey registers `people.json` (Alice, Bob, Carol) and `cities.csv` (Tokyo, Osaka) itself.

- **Select all.** Run `verify.mjs drive --run-id <id> table-mappings`. The check `selectFrom a JSON-mapped table returns every row` shows ids 1 to 3 with names.
- **Filter.** The same run. The check `where filters a mapped table` shows `[{ name: "Bob" }]`.
- **Alias.** The same run. The check `an alias on a mapped table resolves` shows `[{ name: "Carol" }]`.
- **Join.** The same run. The check `a JSON-mapped table joins a CSV-mapped table` pairs Alice and Carol with Tokyo and Bob with Osaka.
- **Proof.** `verify-artifacts/<id>/table-mappings/result.json` has `status: pass` and 4 checks.

## Gotchas

- `read_json` without `columns={...}` infers `BIGINT`, and the rows then come back as BigInt. The journey pins `INTEGER` to compare plain numbers.
- The mapping string goes into the SQL as written. A typo surfaces as a DuckDB parser error in `result.json`'s `error`, not as a Kysely type error.
