# DuckDB datatypes

The package exports `datatypes` helpers that build DuckDB literals Kysely has no builder for: lists, structs, maps, blobs, bit strings, dates and timestamps. A user writes them with `insertInto(...).values(...)` and reads them back as JavaScript values.

## Sub-features

- `dt-list` writes `list([...])` and reads back an array, and a list of timestamps reads back as `Date`s.
- `dt-struct` writes `struct({...})` and reads back an object, and a struct field works in `where`.
- `dt-map` writes `map([[k, v]])` and reads back `[{ key, value }]` entries.
- `dt-blob` writes `blob([...])` and reads back a `Uint8Array`, leading zero bytes kept.
- `dt-bit` writes `bit('0101')`, reads back DuckDB's BIT bytes, and reads `'0101'` through `::VARCHAR`.
- `dt-blob-not-bit` reads a blob whose bytes contain `010101` back as bytes.
- `dt-date` writes `date(Date)` and reads back a UTC-midnight `Date`.
- `dt-timestamp` writes `timestamp(...)` and `timestamptz(...)` and reads back `Date`s, with the offset converted to UTC.
- `dt-numeric-time` reads BIGINT and HUGEINT as exact `bigint`, DECIMAL with a scale as `number` and without one as `bigint`, and TIME as DuckDB's text form. A bigint value passed as a parameter works in writes, filters and arithmetic.
- `dt-interval` writes an INTERVAL as a `sql` literal and reads back `{ months, days, micros }`, and INTERVALs inside a list and a map read back the same way.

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
- **Proof.** `verify-artifacts/<id>/datatypes/result.json` has `status: pass` and 17 checks.

## Gotchas

- BIT and BLOB reach the driver as the same Arrow Binary type with no metadata, so both read back as `Uint8Array`. A BIT value is DuckDB's encoding, one byte holding the padding bit count, then the bits with the padding filled with 1. Select `col::VARCHAR` to read a bit string.
- `at` is a reserved word in DuckDB. A column named `at` fails with a parser error, so the journey uses `seen_at`.
- A MAP reads back as an array of `{ key, value }` entries in DuckDB's order, not as a JS `Map`, so keys of any type survive and the value is JSON-safe. `DuckDBWasmMap<K, V>` types it.
- Timestamps keep milliseconds only. Microseconds are truncated on read.
- HUGEINT reaches the driver as DECIMAL(38, 0), so any DECIMAL with scale 0 also reads back as `bigint`.
- UHUGEINT reaches the driver as Arrow Binary, the same as BLOB, so it reads back as 16 raw bytes. Cast it with `::VARCHAR`.
- TIMETZ loses its offset in Arrow and reads back as the local time text. Cast it with `::VARCHAR` to keep the offset.
- INTERVAL has no helper. Write it as a `sql` literal such as ``sql`INTERVAL '1 day 2 hours'` ``. It reads back as `{ months, days, micros }`, where `micros` holds the whole time part.
- An INTERVAL's time part reaches the driver as 64-bit nanoseconds. A time part longer than 2562047 hours (about 292 years) wraps around before it reaches the driver and reads back wrong.
