# Changelog

## [0.6.0](https://github.com/coji/kysely-duckdb-wasm/compare/kysely-duckdb-wasm-v0.5.0...kysely-duckdb-wasm-v0.6.0) (2026-12-09)


### ⚠ BREAKING CHANGES

* read every column by index and convert UNION members ([#37](https://github.com/coji/kysely-duckdb-wasm/issues/37))
* read MAP as key and value entries ([#35](https://github.com/coji/kysely-duckdb-wasm/issues/35))
* DECIMAL and HUGEINT values read back as number or bigint instead of Uint32Array words, TIME reads back as a string instead of bigint microseconds, and DuckDBWasmDataTypes types BIGINT, INT8, LONG, HUGEINT and UBIGINT as bigint.
* DuckDBWasmDataTypes['BLOB'] is now Uint8Array instead of ArrayBufferLike, and blob() returns RawBuilder<Uint8Array>.

### Features

* export KyselyDuckDbExtension ([98343fb](https://github.com/coji/kysely-duckdb-wasm/commit/98343fb10e45505f09324211ad48170fb6c30b9a))
* export KyselyDuckDbExtension ([6a2c63b](https://github.com/coji/kysely-duckdb-wasm/commit/6a2c63b3634f5ade34b2f79e65fbdf0729581edd))
* export the types the public API references and clear typedoc warnings ([ce063f5](https://github.com/coji/kysely-duckdb-wasm/commit/ce063f51928cf8284626f4699139e8b3502a8098))
* export the types the public API references and clear typedoc warnings ([9a78ba9](https://github.com/coji/kysely-duckdb-wasm/commit/9a78ba9c3960ce2f226b83c8584b1f3c4842eade))


### Bug Fixes

* compile orIgnore, orReplace and replaceInto to DuckDB's INSERT OR ([#39](https://github.com/coji/kysely-duckdb-wasm/issues/39)) ([d2d3710](https://github.com/coji/kysely-duckdb-wasm/commit/d2d371075be92f5df8486bf3be219766f99092df))
* convert LIST and ARRAY elements with the child field ([538c849](https://github.com/coji/kysely-duckdb-wasm/commit/538c849f68d306873444cffbc43d0849a404ac39))
* convert LIST and ARRAY elements with the child field ([4f7894a](https://github.com/coji/kysely-duckdb-wasm/commit/4f7894a705b0cc84c6ff9aaed1407aaeb0443fdd))
* decode INTERVAL values from the Arrow buffer ([#36](https://github.com/coji/kysely-duckdb-wasm/issues/36)) ([40c5cb7](https://github.com/coji/kysely-duckdb-wasm/commit/40c5cb7f0b0652f1c072fcf240fad510de633a2b))
* read DECIMAL, HUGEINT and TIME as JS values and type 64-bit integers as bigint ([#33](https://github.com/coji/kysely-duckdb-wasm/issues/33)) ([e62e7a4](https://github.com/coji/kysely-duckdb-wasm/commit/e62e7a4a85c59ab30906d4fe19148994c84cf28a))
* read every column by index and convert UNION members ([#37](https://github.com/coji/kysely-duckdb-wasm/issues/37)) ([2483671](https://github.com/coji/kysely-duckdb-wasm/commit/24836712aac7449ae344d1001c0642ac27d2e589))
* read MAP as key and value entries ([#35](https://github.com/coji/kysely-duckdb-wasm/issues/35)) ([b1e0281](https://github.com/coji/kysely-duckdb-wasm/commit/b1e028161cf43f47461262bbc29a20c581705cab))
* type BLOB values as Uint8Array ([3bd878b](https://github.com/coji/kysely-duckdb-wasm/commit/3bd878b97cd70bf98f550fc5d62fd429ff0f2fcd))
* validate every CTAS name before creating tables ([55ef370](https://github.com/coji/kysely-duckdb-wasm/commit/55ef37054ae7051ed93f35c31dc04c08451e4d6c))

## [0.5.0](https://github.com/coji/kysely-duckdb-wasm/compare/kysely-duckdb-wasm-v0.4.0...kysely-duckdb-wasm-v0.5.0) (2026-12-09)


### ⚠ BREAKING CHANGES

* BIT columns read back as DuckDB's raw BIT bytes (Uint8Array) instead of a bit string, and DuckDBWasmDataTypes['BIT'] is now Uint8Array. Select `col::VARCHAR` to read a bit string.

### Bug Fixes

* read Arrow binary values as bytes and stop guessing BIT ([59ce528](https://github.com/coji/kysely-duckdb-wasm/commit/59ce52849504c32b6eb178816bbea3bde448ae46))

## [0.4.0](https://github.com/coji/kysely-duckdb-wasm/compare/kysely-duckdb-wasm-v0.3.0...kysely-duckdb-wasm-v0.4.0) (2026-06-08)


### Features

* modernize toolchain (Node 24, pnpm 11) and support kysely 0.29 ([6bad003](https://github.com/coji/kysely-duckdb-wasm/commit/6bad0036c0698afa7214bbf0ec3c14f415fca4a4))


### Bug Fixes

* address review feedback (view detection, deps, tsdown migration) ([50962ff](https://github.com/coji/kysely-duckdb-wasm/commit/50962ff88e2dd9abe35d3808346b0dbe453a6978))

## [0.3.0](https://github.com/coji/kysely-duckdb-wasm/compare/kysely-duckdb-wasm-v0.2.0...kysely-duckdb-wasm-v0.3.0) (2025-11-01)

### Features

- add automated release workflow with release-please ([d060ba4](https://github.com/coji/kysely-duckdb-wasm/commit/d060ba4b88b70c527026d3fc2137ab04ce9699c1))
- upgrade to npm trusted publishing with OIDC ([ea08a46](https://github.com/coji/kysely-duckdb-wasm/commit/ea08a467a552c05eff016bed1da7fa4c7c5f510e))

### Bug Fixes

- add required release-please configuration files ([05b4b03](https://github.com/coji/kysely-duckdb-wasm/commit/05b4b03fca1f640770dbc9dc7f41d094221bf6cf))
