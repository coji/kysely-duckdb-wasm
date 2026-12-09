import type * as duckdb from '@duckdb/duckdb-wasm'
import * as arrow from 'apache-arrow'
import type { DatabaseConnection, Driver, QueryResult } from 'kysely'
import {
  CompiledQuery,
  DeleteQueryNode,
  InsertQueryNode,
  MergeQueryNode,
  RawNode,
  type RootOperationNode,
  UpdateQueryNode,
} from 'kysely'
import { readRows } from './column-reader'

export interface DuckDbWasmDriverConfig {
  database: (() => Promise<duckdb.AsyncDuckDB>) | duckdb.AsyncDuckDB
  onCreateConnection?: (
    connection: duckdb.AsyncDuckDBConnection,
  ) => Promise<void>
}

const containsBigint = (value: unknown): boolean =>
  typeof value === 'bigint' ||
  (typeof value === 'object' &&
    value !== null &&
    Object.values(value).some(containsBigint))

/**
 * The query compiler writes a bigint into the SQL. One that reaches here came
 * through CompiledQuery.raw or inside an array or object, and duckdb-wasm cannot send it
 * as JSON.
 */
const assertNoBigintParameter = (parameters: readonly unknown[]): void => {
  if (parameters.some(containsBigint)) {
    throw new TypeError(
      'A bigint parameter cannot be sent to DuckDB Wasm. Pass each bigint as its own value through the query builder or sql`` (for a list use datatypes.list() or sql.join()), or pass it to CompiledQuery.raw as a string.',
    )
  }
}

export class DuckDbWasmDriver implements Driver {
  readonly #config: DuckDbWasmDriverConfig
  #db?: duckdb.AsyncDuckDB

  constructor(config: DuckDbWasmDriverConfig) {
    this.#config = Object.freeze({ ...config })
  }

  async init(): Promise<void> {
    if (this.#db) return // idempotent
    this.#db =
      typeof this.#config.database === 'function'
        ? await this.#config.database()
        : this.#config.database
  }

  async acquireConnection(): Promise<DatabaseConnection> {
    const db = this.#db
    if (!db) {
      throw new Error(
        'DuckDbWasmDriver not initialized. Call init() before acquiring connections.',
      )
    }
    const conn = await db.connect()
    if (this.#config.onCreateConnection) {
      await this.#config.onCreateConnection(conn)
    }
    return new DuckDBConnection(conn)
  }

  async beginTransaction(connection: DatabaseConnection): Promise<void> {
    await connection.executeQuery(CompiledQuery.raw('BEGIN'))
  }

  /** Commits the open transaction with `COMMIT`. */
  async commitTransaction(connection: DatabaseConnection): Promise<void> {
    await connection.executeQuery(CompiledQuery.raw('COMMIT'))
  }

  async rollbackTransaction(connection: DatabaseConnection): Promise<void> {
    await connection.executeQuery(CompiledQuery.raw('ROLLBACK'))
  }

  async releaseConnection(connection: DatabaseConnection): Promise<void> {
    await (connection as DuckDBConnection).disconnect()
  }

  async destroy(): Promise<void> {
    if (this.#db) {
      await this.#db.terminate()
      this.#db = undefined
    }
  }
}

/**
 * DuckDB answers INSERT, UPDATE and DELETE without RETURNING with one row
 * holding a "Count" column. A query built with Kysely says whether it is such
 * a statement. Raw SQL, or a CompiledQuery made without Kysely, does not, so
 * only DuckDB's own result shape counts.
 */
const returnsRowCount = (
  node: RootOperationNode | undefined,
  result: arrow.Table | arrow.RecordBatch,
): boolean => {
  if (
    node &&
    (InsertQueryNode.is(node) ||
      UpdateQueryNode.is(node) ||
      DeleteQueryNode.is(node) ||
      MergeQueryNode.is(node))
  ) {
    return !node.returning
  }
  if (node && !RawNode.is(node)) return false
  const [field] = result.schema.fields
  return (
    result.schema.fields.length === 1 &&
    result.numRows === 1 &&
    field.name === 'Count' &&
    arrow.DataType.isInt(field.type)
  )
}

class DuckDBConnection implements DatabaseConnection {
  readonly #conn: duckdb.AsyncDuckDBConnection

  constructor(conn: duckdb.AsyncDuckDBConnection) {
    this.#conn = conn
  }

  async executeQuery<O>(compiledQuery: CompiledQuery): Promise<QueryResult<O>> {
    const { sql, parameters } = compiledQuery
    assertNoBigintParameter(parameters)
    const stmt = await this.#conn.prepare(sql)
    try {
      const result = await stmt.query(...parameters)
      return this.formatToResult(result, compiledQuery)
    } finally {
      // Ensure statement resources are released
      try {
        await (stmt as any).close?.()
      } catch {
        /* ignore */
      }
    }
  }

  async *streamQuery<R>(
    compiledQuery: CompiledQuery,
  ): AsyncIterableIterator<QueryResult<R>> {
    const { sql, parameters } = compiledQuery
    assertNoBigintParameter(parameters)
    const stmt = await this.#conn.prepare(sql)
    let iter: AsyncIterable<any>
    try {
      iter = await (stmt as any).send(...parameters)
    } catch (e) {
      // If sending fails, close statement before rethrowing
      try {
        await (stmt as any).close?.()
      } catch {
        /* ignore */
      }
      throw e
    }

    try {
      for await (const result of iter as any) {
        yield this.formatToResult(result, compiledQuery)
      }
    } finally {
      // Close the statement once iteration completes or is aborted
      try {
        await (stmt as any).close?.()
      } catch {
        /* ignore */
      }
    }
  }

  private formatToResult<O>(
    result: arrow.Table | arrow.RecordBatch,
    compiledQuery: CompiledQuery,
  ): QueryResult<O> {
    if (returnsRowCount(compiledQuery.query, result)) {
      const count = (result.get(0) as Record<string, unknown> | null)?.Count
      return {
        rows: [],
        numAffectedRows:
          typeof count === 'bigint' ? count : BigInt(Number(count ?? 0)),
      }
    }
    return { rows: readRows<O>(result) }
  }

  async disconnect(): Promise<void> {
    return this.#conn.close()
  }
}
