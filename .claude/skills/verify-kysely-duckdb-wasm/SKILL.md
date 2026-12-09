---
name: verify-kysely-duckdb-wasm
description: Prove a change to @coji/kysely-duckdb-wasm works the way a library user sees it. Packs the package, installs the tarball into a fresh Vite app that boots DuckDB Wasm as the README shows, and drives each user-facing feature (tableMappings, CRUD and transactions, datatypes helpers, introspection, createTablesAsSelect) in headless Chromium, keeping a JSON result, screenshot and console log per feature. Use after changing src/, bumping kysely or duckdb-wasm, or before a release, when unit tests alone do not show the published build works.
---

# Verify kysely-duckdb-wasm

The surface is a library. A user installs the npm package next to `kysely` and `@duckdb/duckdb-wasm`, boots DuckDB in a browser Worker, and passes it to `DuckDbDialect`. This skill drives exactly that path. It tests the packed tarball, not `src/`, so a broken `exports` map, a missing `dist/` file or a bad build shows up here even when `pnpm test` passes.

The harness is `.claude/skills/verify-kysely-duckdb-wasm/harness/verify.mjs`. Run every command below from the repo root. It needs Node 24 and pnpm, which the repo already uses, and the repo's dev dependencies installed (`pnpm install`).

## Launch

```bash
H=.claude/skills/verify-kysely-duckdb-wasm/harness/verify.mjs
RUN=$($H launch)
```

`launch` does all of this and prints only the run ID on stdout:

1. Runs `pnpm run build` and `pnpm pack` in the repo.
2. Copies `harness/consumer/` to `$TMPDIR/kdw-verify/<run-id>/app`.
3. Installs the tarball there with the same `kysely`, `@duckdb/duckdb-wasm` and `apache-arrow` versions as the repo's `devDependencies`, plus `vite@^8`.
4. Starts the Vite dev server on a free port, bound to `127.0.0.1`.

Launch returns once the page responds with `data-app="kdw-verify"`. That takes about 10 to 30 seconds, most of it the install. Progress goes to stderr. Pass `--run-id <id>` to pick the ID yourself.

Every run gets its own directory and port, so two runs can go side by side. Nothing is shared with the user's dev server or with `pnpm test`.

## Doctor

```bash
$H doctor --run-id "$RUN"
```

Read-only. It prints JSON and exits non-zero unless all of these hold:

- `processAlive`. The Vite process this run started is still up.
- `pageServed`. The URL serves the consumer page.
- `workerServed`. Vite serves the DuckDB worker file.
- `installedVersion`. The installed package version equals the repo's `package.json` version.
- `distMatchesRepoBuild`. The installed `dist/index.js` is byte-identical to the repo's current `dist/index.js`. If this is false, someone rebuilt after launch, so clean up and launch again.
- `chromiumLaunches`. Playwright can start headless Chromium. If not, run `pnpm exec playwright install chromium`.

Run doctor first whenever a drive fails in a way that looks like the environment.

## Drive

```bash
$H drive --run-id "$RUN" table-mappings crud datatypes introspection ctas
```

Each feature opens `http://127.0.0.1:<port>/?feature=<id>` in a fresh headless Chromium page. The page boots its own DuckDB instance, runs the feature's user journey through the public API, and records every observation as a check that holds the actual value and the expected value. The driver waits for `#result[data-status]` (`pass` or `fail`), up to 60 seconds. It exits non-zero if any feature fails.

The journeys live in `harness/consumer/src/features/<id>.js`, and `features/README.md` indexes what each one proves. To add a journey, write `features/<id>.js` exporting `run({ duck, createDb, check })`, register it in `consumer/src/main.js` and in `FEATURES` in `verify.mjs`, and add a map entry.

## Evidence

Each feature writes to `verify-artifacts/<run-id>/<feature>/` in the repo. The directory is gitignored.

- `result.json` holds every check with `actual` and `expected`, plus `error` if the journey threw. BigInts appear as `"1n"`, Dates as `"Date(<ISO>)"`, and byte arrays as `"Uint8Array[...]"`.
- `screenshot.png` shows the rendered check table, with the feature name and PASS or FAIL.
- `console.log` holds the page console and uncaught errors.

Proof standards:

- Go through the packed package and the public API only. Never import from `src/` or from unexported modules in a journey.
- A write is proven by a second read, not by the write's return value alone. `crud` re-selects after update, delete and both transactions.
- Report a feature as verified only from its own `result.json` with `status: pass`. A pass on one feature says nothing about another.
- If a journey fails because a precondition is missing, report the failure and its reason. Do not loosen the expected value to make it pass.

## Cleanup

```bash
$H cleanup --run-id "$RUN"
```

Cleanup stops the Vite process group this run started (by the PID in its `state.json`, never by process name) and deletes `$TMPDIR/kdw-verify/<run-id>/`. It keeps `verify-artifacts/<run-id>/`. Run it after every attempt, failed ones included. If a launch dies before writing `state.json`, delete `$TMPDIR/kdw-verify/<run-id>/` by hand.

## One-shot

```bash
H=.claude/skills/verify-kysely-duckdb-wasm/harness/verify.mjs
RUN=$($H launch) && $H doctor --run-id "$RUN" && $H drive --run-id "$RUN" table-mappings crud datatypes introspection ctas; $H cleanup --run-id "$RUN"
```
