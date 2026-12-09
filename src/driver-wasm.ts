import type * as duckdb from '@duckdb/duckdb-wasm'
import * as arrow from 'apache-arrow'
import type { DatabaseConnection, Driver, QueryResult } from 'kysely'
import { CompiledQuery } from 'kysely'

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

/**
 * Arrow hands a DECIMAL as little-endian 32-bit words of a two's complement
 * integer. Scale 0 (HUGEINT arrives as DECIMAL(38, 0)) stays exact as bigint.
 */
const decimalToJs = (words: Uint32Array, scale: number): bigint | number => {
  let n = 0n
  for (let i = words.length - 1; i >= 0; i--) {
    n = (n << 32n) | BigInt(words[i])
  }
  const bits = BigInt(words.length * 32)
  if (n >> (bits - 1n)) n -= 1n << bits
  if (scale === 0) return n
  const sign = n < 0n ? '-' : ''
  const digits = (n < 0n ? -n : n).toString().padStart(scale + 1, '0')
  return Number(`${sign}${digits.slice(0, -scale)}.${digits.slice(-scale)}`)
}

/** DuckDB sends TIME as microseconds since midnight. */
const timeToString = (micros: number): string => {
  const pad = (n: number, width = 2) => String(n).padStart(width, '0')
  const hours = Math.floor(micros / 3_600_000_000)
  const minutes = Math.floor(micros / 60_000_000) % 60
  const seconds = Math.floor(micros / 1_000_000) % 60
  const fraction = micros % 1_000_000
  const hms = `${pad(hours)}:${pad(minutes)}:${pad(seconds)}`
  return fraction === 0 ? hms : `${hms}.${pad(fraction, 6).replace(/0+$/, '')}`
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
      return this.formatToResult(result)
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
        yield this.formatToResult(result)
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
  ): QueryResult<O> {
    const fields = result.schema.fields
    const fieldCount = fields.length
    const rowsArray =
      typeof (result as any).toArray === 'function'
        ? (result as any).toArray()
        : []

    // Detect DML without RETURNING: single count-like column
    if (fieldCount === 1 && rowsArray.length >= 1) {
      const firstField = fields[0]
      const colName = firstField ? firstField.name : undefined
      if (
        colName === 'Count' ||
        colName === 'count' ||
        colName === 'changes' ||
        colName === 'rows_affected'
      ) {
        const firstRow =
          typeof (result as any).get === 'function'
            ? (result as any).get(0)
            : rowsArray[0]
        const v = firstRow && colName ? firstRow[colName] : undefined
        const out: QueryResult<O> = { rows: [] as O[] } as any
        if (typeof v === 'number') (out as any).numAffectedRows = BigInt(v)
        else if (typeof v === 'bigint') (out as any).numAffectedRows = v
        return out
      }
    }

    // Otherwise, treat as row-producing result (SELECT or DML ... RETURNING)
    const rows = rowsArray.map((row: any) => {
      const plainObject: any = {}
      for (let i = 0; i < fields.length; i++) {
        const field = fields[i]
        const key = field.name
        const value = row[key]
        plainObject[key] = this.convertArrowValue(value, field)
      }
      return plainObject
    })
    return { rows: rows as O[] }
  }

  private convertArrowValue(value: any, field: arrow.Field): any {
    if (value == null) {
      return value
    }

    const type = field.type

    // Handle Map type first with explicit check
    if (type.typeId === 17 || type.typeId === arrow.Type.Map) {
      // DuckDB maps: use the original object structure instead of toArray()
      if (value && typeof value === 'object') {
        // The value object already contains the key-value pairs
        const entries = Object.entries(value)
        if (entries.length > 0) {
          const pairs = entries.map(([key, val]) => `${key}=${val}`)
          return `{${pairs.join(', ')}}`
        }
      }
    }

    // Handle different DuckDB/Arrow data types based on both Arrow type and DuckDB metadata
    switch (type.typeId) {
      case arrow.Type.Decimal:
        return decimalToJs(value as Uint32Array, (type as arrow.Decimal).scale)

      case arrow.Type.Time:
        return timeToString(Number(value))

      case arrow.Type.Date:
      case arrow.Type.DateDay: {
        return this.toDateFromValue(value)
      }

      case arrow.Type.DateMillisecond: {
        return this.toDateFromValue(value)
      }

      case arrow.Type.Timestamp: {
        if (value instanceof Date) return value
        if (typeof value === 'string') {
          // Normalize to ISO string. If no timezone provided, assume UTC.
          if (/Z|[+-]\d{2}:?\d{2}$/.test(value)) {
            // Has timezone info
            return new Date(value.replace(' ', 'T'))
          }
          const iso = `${value.replace(' ', 'T')}Z`
          return new Date(iso)
        }
        if (typeof value === 'number' || typeof value === 'bigint') {
          // Treat as milliseconds since epoch (DuckDB WASM Arrow tends to use ms)
          return new Date(Number(value))
        }
        break
      }

      case arrow.Type.Struct:
        if (value && typeof value === 'object') {
          const structType = type as arrow.Struct
          const result: any = {}
          if (Array.isArray(value)) {
            // If value is an array, map to struct field names
            structType.children.forEach((childField, index) => {
              if (index < value.length) {
                result[childField.name] = this.convertArrowValue(
                  value[index],
                  childField,
                )
              }
            })
          } else {
            // If value has properties, use them directly
            for (const [key, val] of Object.entries(value)) {
              const childField = structType.children.find((f) => f.name === key)
              if (childField) {
                result[key] = this.convertArrowValue(val, childField)
              } else {
                result[key] = val
              }
            }
          }
          return result
        }
        break

      case arrow.Type.List:
      case arrow.Type.FixedSizeList:
        if (value?.[Symbol.iterator]) {
          const child = type.children[0]
          return Array.from(value as Iterable<unknown>, (v) =>
            this.convertArrowValue(v, child),
          )
        }
        break

      case arrow.Type.Binary:
      case arrow.Type.LargeBinary:
      case arrow.Type.FixedSizeBinary:
        if (ArrayBuffer.isView(value)) {
          return new Uint8Array(
            value.buffer.slice(
              value.byteOffset,
              value.byteOffset + value.byteLength,
            ),
          )
        }
        break

      case arrow.Type.Interval:
        if (Array.isArray(value) && value.length >= 3) {
          return {
            months: value[0] || 0,
            days: value[1] || 0,
            micros: value[2] || 0,
          }
        } else if (Array.isArray(value) && value.length >= 2) {
          // Handle case where only months and days are provided
          return {
            months: value[0] || 0,
            days: value[1] || 0,
            micros: 0,
          }
        } else if (value && ArrayBuffer.isView(value)) {
          // Handle Int32Array for Interval type
          const arr = Array.from(value as Int32Array)

          // Check the Arrow interval unit type to determine how to interpret the values
          const intervalType = field.type as any
          const unit = intervalType.unit

          if (arr.length >= 4) {
            // MONTH_DAY_NANO format: [months, days, nanos_high, nanos_low] (64-bit nano split into two 32-bit)
            const months = arr[0] || 0
            const days = arr[1] || 0
            const nanosHigh = arr[2] || 0
            const nanosLow = arr[3] || 0
            // Combine high and low 32-bit parts to get full 64-bit nanoseconds, then convert to micros
            const nanos = nanosHigh * 2 ** 32 + nanosLow
            const micros = Math.floor(nanos / 1000)
            return {
              months: months,
              days: days,
              micros: micros,
            }
          } else if (arr.length >= 3) {
            return {
              months: arr[0] || 0,
              days: arr[1] || 0,
              micros: arr[2] || 0,
            }
          } else if (arr.length >= 2) {
            // Handle different interval units properly
            if (unit === arrow.IntervalUnit.YEAR_MONTH) {
              // For YEAR_MONTH intervals: [years, months]
              const years = arr[0] || 0
              const additionalMonths = arr[1] || 0
              return {
                months: years * 12 + additionalMonths,
                days: 0,
                micros: 0,
              }
            } else if (unit === arrow.IntervalUnit.DAY_TIME) {
              // For DAY_TIME intervals: [days, milliseconds]
              return {
                months: 0,
                days: arr[0] || 0,
                micros: (arr[1] || 0) * 1000, // convert milliseconds to microseconds
              }
            } else if (unit === arrow.IntervalUnit.MONTH_DAY_NANO) {
              // For MONTH_DAY_NANO intervals with only 2 values: it appears DuckDB may be
              // representing INTERVAL '1' YEAR as [months_in_year, 0] where 1 year = 12 months
              // But we're seeing [1, 0] which suggests it's [years, additional_months]
              // Let's check if the first value needs to be converted from years to months
              const possibleYears = arr[0] || 0
              const additionalMonths = arr[1] || 0
              return {
                months: possibleYears * 12 + additionalMonths,
                days: 0,
                micros: 0,
              }
            } else {
              // Default fallback - assume months and days
              return {
                months: arr[0] || 0,
                days: arr[1] || 0,
                micros: 0,
              }
            }
          }
        }
        break
    }

    // Fallback to generic conversion
    if (value && typeof value === 'object') {
      // Handle TypedArrays
      if (ArrayBuffer.isView(value)) {
        return Array.from(value as any)
      }

      // Handle Arrow Vector types
      if (value.toArray && typeof value.toArray === 'function') {
        const result = value.toArray()
        if (ArrayBuffer.isView(result)) {
          return Array.from(result as any)
        }
        return result
      }

      // Handle other object types
      if (value.valueOf && typeof value.valueOf === 'function') {
        return value.valueOf()
      }
      if (value.toJSON && typeof value.toJSON === 'function') {
        return value.toJSON()
      }
    }

    return value
  }

  private toDateFromValue(value: any): any {
    if (value instanceof Date) return value

    if (typeof value === 'number' || typeof value === 'bigint') {
      const num = Number(value)
      if (Number.isNaN(num)) return new Date(NaN)
      // Heuristic: small numbers are likely days since epoch, large are ms
      if (Math.abs(num) < 1e7) {
        return new Date(num * 86400000)
      }
      return new Date(num)
    }

    if (typeof value === 'string') {
      // Accept YYYY-MM-DD or YYYY-MM-DD[ T]HH:mm:ss(.fraction)
      const m = value.match(
        /^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?)?$/,
      )
      if (m) {
        const y = parseInt(m[1], 10)
        const mo = parseInt(m[2], 10) - 1
        const d = parseInt(m[3], 10)
        const hh = m[4] ? parseInt(m[4], 10) : 0
        const mm = m[5] ? parseInt(m[5], 10) : 0
        const ss = m[6] ? parseInt(m[6], 10) : 0
        let ms = 0
        if (m[7]) {
          // Fraction can be up to microseconds; truncate to milliseconds
          const frac = `${m[7]}000`.slice(0, 3) // pad to 3 and slice
          ms = parseInt(frac, 10)
        }
        return new Date(Date.UTC(y, mo, d, hh, mm, ss, ms))
      }
      const parsed = new Date(value)
      if (!Number.isNaN(parsed.getTime())) return parsed
      return new Date(NaN)
    }

    if (value && ArrayBuffer.isView(value) && (value as any).length === 1) {
      const num = Number((value as any)[0])
      if (!Number.isNaN(num)) {
        if (Math.abs(num) < 1e7) return new Date(num * 86400000)
        return new Date(num)
      }
    }

    return value
  }

  async disconnect(): Promise<void> {
    return this.#conn.close()
  }
}
