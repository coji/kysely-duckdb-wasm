# Kysely Dialect for DuckDB Wasm

[![test](https://github.com/runoshun/kysely-duckdb/actions/workflows/test.yml/badge.svg)](https://github.com/runoshun/kysely-duckdb/actions/workflows/test.yml)

This dialect allows you to use [Kysely](https://kysely.dev/) with [DuckDB Wasm](https://duckdb.org/docs/api/wasm/overview.html).

This is forked from [kysely-duckdb](https://github.com/runoshun/kysely-duckdb).

### Installation

```bash
npm install --save kysely @duckdb/duckdb-wasm @coji/kysely-duckdb-wasm
```

### Usage

```ts
import * as duckdb from '@duckdb/duckdb-wasm'
import duckdbWorker from '@duckdb/duckdb-wasm/dist/duckdb-browser-eh.worker.js?worker'
import duckdbWasm from '@duckdb/duckdb-wasm/dist/duckdb-eh.wasm?url'
import { Kysely } from 'kysely'
import { DuckDbDialect } from '@coji/kysely-duckdb-wasm'

const logger = new duckdb.ConsoleLogger(duckdb.LogLevel.ERROR)
const worker = new duckdbWorker()
const db = new duckdb.AsyncDuckDB(logger, worker)
await db.instantiate(duckdbWasm)

const duckdbDialect = new DuckDbDialect({
  database: db,
  tableMappings: {},
})

const kysely = new Kysely<DatabaseSchema>({ dialect: duckdbDialect })
const res = await kysely.selectFrom('person').selectAll().execute()
```

### Configurations

The configuration object of `DuckDbDialect` can contain the following properties:

- `tableMappings`: A mapping of table names in Kysely to DuckDB table expressions. This is useful if you want to use DuckDB's external data sources, such as JSON files or CSV files.

DuckDB Wasm cannot send a bigint as a query parameter, so the dialect writes a bigint value into the SQL as `CAST(<value> AS BIGINT)`, or `HUGEINT` when it does not fit. A value outside HUGEINT throws a `RangeError`. A bigint inside an array or object parameter, or in `CompiledQuery.raw` parameters, bypasses this and throws. Build a list with `datatypes.list()` or `sql.join()`, and pass a string to `CompiledQuery.raw`.

### Create Tables from Queries (Experimental Feature)

`KyselyDuckDbExtension` is a `Kysely` subclass with `createTablesAsSelect`. It runs `CREATE TABLE ... AS (<query>)` for each entry and returns the same instance, typed with the new tables.

```ts
import { DuckDbDialect, KyselyDuckDbExtension } from '@coji/kysely-duckdb-wasm'

interface Database {
  person: { id: number; first_name: string; age: number }
}

const db = new KyselyDuckDbExtension<Database>({ dialect: duckdbDialect })
const db2 = await db.createTablesAsSelect({
  adults: db
    .selectFrom('person')
    .select(['id', 'first_name'])
    .where('age', '>=', 18),
})
const adults = await db2.selectFrom('adults').selectAll().execute()
```

Table names must match `^[A-Za-z_][A-Za-z0-9_]*$`. If any name does not, it throws before any table is created. The returned instance has `createTablesAsSelect` too, so calls can be chained.

### DuckDB DataTypes Supports (Experimental Feature)

DuckDB supports various data types like arrays, structs, blobs and more.
Kysely has not built in supports for these types, but it can handle almost
of these using [raw SQL](https://kysely.dev/docs/recipes/raw-sql) feature.

This package includes some shallow helper for these types.

```ts
import type {
  DuckDBWasmDataTypes,
  DuckDBWasmMap,
} from '@coji/kysely-duckdb-wasm'
import { datatypes } from '@coji/kysely-duckdb-wasm'

// DuckDBWasmDataTypes: type mappings for table schema
export interface Database {
  t1: {
    int_list: number[];
    string_list: string[];
    map1: DuckDBWasmMap<number, number>; // entries such as [{ key: 1, value: 2 }]
    struct1: {
      x: number;
      y: string;
    };
    bitstring1: DuckDBWasmDataTypes["BIT"]; // DuckDB's raw BIT bytes. Select `bitstring1::VARCHAR` to read '010101'.
    blob1: DuckDBWasmDataTypes["BLOB"];
    bool1: DuckDBWasmDataTypes["BOOLEAN"];
    date1: DuckDBWasmDataTypes["DATE"];
    timestamp1: DuckDBWasmDataTypes["TIMESTAMP"];
    timestamptz1: DuckDBWasmDataTypes["TIMESTAMPTZ"];
    interval1: DuckDBWasmDataTypes["INTERVAL"];
    bigint1: DuckDBWasmDataTypes["BIGINT"]; // bigint. HUGEINT and UBIGINT are bigint too.
    decimal1: DuckDBWasmDataTypes["DECIMAL"]; // number, or bigint when the scale is 0. A number keeps about 15 significant digits, so read wider values with ::VARCHAR
    time1: DuckDBWasmDataTypes["TIME"]; // string such as '12:34:56.789'
  };
}

...

// datatypes: type constructors
const kysely = new Kysely<Database>({ dialect: duckDbDialect })
await kysely
  .insertInto("t1")
  .values([{
    int_list: datatypes.list([3, 4, 5]),
    string_list: datatypes.list(["d", "e", "f"]),
    map1: datatypes.map([[1, 2], [3, 4]]),
    struct1: datatypes.struct({
      x: sql`${1}`,
      y: sql`${"aaa"}`,
    }),
    bitstring1: datatypes.bit('010101'),
    blob1: datatypes.blob(new Uint8Array([0xBB, 0xCC])),
    bool1: true,
    date1: datatypes.date(new Date()),
    timestamp1: datatypes.timestamp(new Date()),
    timestamptz1: datatypes.timestamptz(new Date().toISOString().slice(0, -1) + '+03:00'),
    interval1: sql`INTERVAL 1 YEAR`,
    bigint1: 9007199254740993n, // written into the SQL as CAST(9007199254740993 AS BIGINT)
    decimal1: 12.5,
    time1: '12:34:56.789',
  }])
  .execute();
```

A UNION value reads back as the member's own value, converted like a column of that type. TIMETZ reads back as a string such as `'12:34:56.789'`.

### Known Limitations

Some values cannot be read back exactly. Select them with `::VARCHAR` to get DuckDB's own text.

- DECIMAL with a scale reads back as a `number`, which keeps about 15 significant digits.
- UHUGEINT and VARINT read back as raw bytes (`Uint8Array`), because DuckDB sends them to Arrow as binary.
- TIMETZ loses its UTC offset: `TIMETZ '12:34:56+03'` reads back as `'12:34:56'`.
- INTERVAL `micros` is a `number`, exact up to 2^53 microseconds (about 285 years). DuckDB itself overflows the time part of an INTERVAL past about 292 years when it sends the value.
- A raw SQL query (`` sql`...` `` or `CompiledQuery.raw`) whose result is one row of one integer column named `Count` reads as a DML result: `rows` is empty and the value is in `numAffectedRows`. DuckDB answers INSERT, UPDATE and DELETE in that shape, and raw SQL does not say which statement it is. Queries built with Kysely do not have this problem.
- `orIgnore()` compiles to DuckDB's `INSERT OR IGNORE`. `orReplace()` and `replaceInto()` compile to `ON CONFLICT DO UPDATE SET` each inserted column, which is what DuckDB's `INSERT OR REPLACE` means; DuckDB's own `OR REPLACE` keeps the old value of a column with a secondary index. A column that no row sets keeps its old value, unlike MySQL's delete-then-insert. In a multi-row `values([...])`, Kysely writes `DEFAULT` for a column one row leaves out and another row sets, so that row's column becomes its default. If one statement repeats a key, DuckDB keeps the first row. They need a column list, so with `.expression(...)` add `.columns([...])`; without one they throw. All three need a PRIMARY KEY or UNIQUE constraint and cannot be combined with `onConflict()`. On a table with more than one such constraint, `orReplace()` and `replaceInto()` fail; use `onConflict((oc) => oc.column(...).doUpdateSet(...))` there. `orAbort()`, `orFail()` and `orRollback()` have no DuckDB equivalent.
