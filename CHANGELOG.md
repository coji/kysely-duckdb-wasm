# Changelog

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
