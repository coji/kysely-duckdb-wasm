import { type RawBuilder, sql } from 'kysely'

/** A DuckDB MAP as ordered entries, so keys of any type survive. */
export type DuckDBWasmMap<K = unknown, V = unknown> = { key: K; value: V }[]

export type DuckDBWasmDataTypes = {
  BIT: Uint8Array
  BLOB: Uint8Array
  BOOLEAN: boolean
  DATE: Date
  ENUM: string
  DECIMAL: number | bigint
  TIME: string
  INTERVAL: { months: number; days: number; micros: number }

  TINYINT: number
  INT1: number
  SMALLINT: number
  INT2: number
  SHORT: number
  INTEGER: number
  INT4: number
  INT: number
  SIGNED: number
  BIGINT: bigint
  INT8: bigint
  LONG: bigint
  HUGEINT: bigint
  UTINYINT: number
  USMALLINT: number
  UINTEGER: number
  UBIGINT: bigint

  VARCHAR: string
  CHAR: string
  BPCHAR: string
  TEXT: string
  STRING: string

  MAP: DuckDBWasmMap

  // duckdb 0.8.1
  TIMESTAMP: Date
  DATETIME: Date
  TIMESTAMPTZ: Date
  TIMESTAMP_WITH_TIME_ZONE: Date
}

// constructors
export const bit = (value: string): RawBuilder<Uint8Array> => sql`${value}::BIT`
export const blob = (
  buf: Uint8Array | ArrayBufferLike | number[],
): RawBuilder<Uint8Array> => {
  const u8 = Array.isArray(buf)
    ? new Uint8Array(buf)
    : buf instanceof Uint8Array
      ? buf
      : new Uint8Array(buf as ArrayBufferLike)
  // Build DuckDB blob literal string like "\xAA\xBB\xCC" and cast to BLOB.
  const parts: string[] = []
  for (let i = 0; i < u8.length; i++) {
    parts.push(`\\x${u8[i].toString(16).padStart(2, '0')}`)
  }
  const hex = parts.join('')
  return sql`${hex}::BLOB`
}
export const date = (date: Date): RawBuilder<Date> =>
  sql`${date.toISOString().substring(0, 10)}::DATE`
// const interval = ...
export const list = <T>(values: T[]): RawBuilder<any[]> =>
  sql`list_value(${sql.join(values)})`
export const map = <K, V>(values: [K, V][]): RawBuilder<any> => {
  const toEntry = ([k, v]: [K, V]) => sql`(${k}, ${v})`
  return sql`map_from_entries([${sql.join(values.map(toEntry))}])`
}
const isRawBuilder = (v: unknown): v is RawBuilder<any> =>
  !!v && typeof (v as any).toOperationNode === 'function'

export const struct = (
  values: Record<string, RawBuilder<any> | unknown>,
): RawBuilder<any> => {
  const IDENTIFIER_RE = /^[A-Za-z_][A-Za-z0-9_]*$/
  Object.keys(values).forEach((k) => {
    if (!IDENTIFIER_RE.test(k)) {
      throw new Error(
        `Invalid struct key: ${k}. Keys must match ${IDENTIFIER_RE.source}`,
      )
    }
  })
  return sql`{${sql.join(
    Object.entries(values).map(([key, value]) =>
      isRawBuilder(value)
        ? sql`${sql.lit(key)}: ${value}`
        : sql`${sql.lit(key)}: ${sql.val(value)}`,
    ),
  )}}`
}
export const timestamp = <T extends Date | string>(value: T): RawBuilder<T> => {
  if (typeof value === 'string') {
    return sql`${value}::TIMESTAMP`
  } else {
    return sql`${value.toISOString().slice(0, -1)}::TIMESTAMP`
  }
}

export const timestamptz = <T extends Date | string>(
  value: T,
): RawBuilder<Date> => {
  if (typeof value === 'string') {
    return sql`${value}::TIMESTAMPTZ`
  } else {
    return sql`${value.toISOString()}::TIMESTAMPTZ`
  }
}
