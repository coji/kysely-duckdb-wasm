# DuckDB datatypes

The package exports `datatypes` helpers that build DuckDB literals Kysely has no builder for: lists, structs, maps, blobs, bit strings, dates and timestamps. A user writes them with `insertInto(...).values(...)` and reads them back as JavaScript values.

## Sub-features

- `dt-list` writes `list([...])` and reads back an array.
- `dt-struct` writes `struct({...})` and reads back an object, and a struct field works in `where`.
- `dt-map` writes `map([[k, v]])` and reads back a `{k=v}` string.
- `dt-blob` writes `blob([...])` and reads back a `Uint8Array`, leading zero bytes kept.
- `dt-bit` writes `bit('0101')` and reads back the bit string.
- `dt-date` writes `date(Date)` and reads back a UTC-midnight `Date`.
- `dt-timestamp` writes `timestamp(...)` and `timestamptz(...)` and reads back `Date`s, with the offset converted to UTC.

## How to get to it (user POV)

- `import { datatypes } from '@coji/kysely-duckdb-wasm'`.
- Use a helper as a value in `insertInto(...).values({...})`.
- Read with `selectFrom(...).selectAll()`.

## Driving it with verify.mjs

Preconditions:

- A healthy run from `verify.mjs launch`.
- The journey creates the `typed` table with raw `CREATE TABLE` SQL.

- **Insert.** Run `verify.mjs drive --run-id <id> datatypes`. The check `insert with every helper stores one row` reads `"1n"`.
- **Read back.** The same run. One check per helper compares the read value, for example `Uint8Array[0,170,255]` for the blob and `Date(2024-02-29T03:34:56.789Z)` for the `+09:00` timestamptz.
- **Filter on a struct field.** The same run. The check `a struct field works in where` returns id 1.
- **Proof.** `verify-artifacts/<id>/datatypes/result.json` has `status: pass` and 10 checks. As of 0.4.0 it fails on `dt-bit`. See Gotchas.

## Gotchas

- Known failure as of 0.4.0: `bit('0101')` reads back as `Uint8Array[4,245]`, not `'0101'`. The driver recognizes BIT only when the bytes contain the pattern `010101`, so other BIT values come back as BLOB bytes. DuckDB stores BIT as one byte holding the padding bit count, then the bits with the padding filled with 1. Keep the expected value `'0101'` until the driver decodes that format.
- `at` is a reserved word in DuckDB. A column named `at` fails with a parser error, so the journey uses `seen_at`.
- `map()` reads back as a string such as `{k=v}`, not as a `Map`. That matches `DuckDBWasmDataTypes['MAP']`.
- Timestamps keep milliseconds only. Microseconds are truncated on read.
