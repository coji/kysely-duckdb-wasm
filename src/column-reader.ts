import * as arrow from 'apache-arrow'

/**
 * Reads one cell of one column of one RecordBatch, by row index.
 *
 * One reader per column holds that column's Arrow buffers and the readers of
 * its children, so each type's JS shape is decided once per result instead of
 * once per value. A row value cannot say which type it came from, so reading by
 * index is what lets a UNION member and an INTERVAL convert like any other
 * value.
 */
type CellReader = (index: number) => unknown

const INTERVAL_BYTES = 16
const NANOS_PER_MICRO = 1000n

/** Reads every row of a query result as a plain object per row. */
export function readRows<O>(result: arrow.Table | arrow.RecordBatch): O[] {
  // Arrow keeps every column of `SELECT 1 AS a, 2 AS a`, while a row object
  // holds one value per name. The first column of a name wins, as Arrow's own
  // row proxy has it.
  const columns = result.schema.fields
    .map((field, index) => ({ name: field.name, index }))
    .filter(({ name }, i, all) => all.findIndex((c) => c.name === name) === i)
  const batches = 'batches' in result ? result.batches : [result]
  const rows: O[] = []
  for (const batch of batches) {
    // apache-arrow 17 leaves the nested columns of a batch of no rows without
    // children, so no reader can be built from one. It holds no value to read.
    if (batch.numRows === 0) continue
    const readers = columns.map(({ name, index }) =>
      cellReader(batch.getChildAt(index)!, name),
    )
    for (let index = 0; index < batch.numRows; index++) {
      const row: Record<string, unknown> = {}
      for (let i = 0; i < columns.length; i++) {
        row[columns[i].name] = readers[i](index)
      }
      rows.push(row as O)
    }
  }
  return rows
}

/**
 * `vector` must hold a single chunk, as a column of one RecordBatch does. Its
 * own type decides how to read it. A schema field's type cannot: two columns of
 * one name read as the same type in `result.schema`, where `SELECT 1 AS a,
 * DATE '2024-01-02' AS a` calls both columns Date32. `name` only names the
 * column in an error.
 */
function cellReader(vector: arrow.Vector, name: string): CellReader {
  const type: arrow.DataType = vector.type
  const data = vector.data[0]
  const childReader = (i: number) =>
    cellReader(vector.getChildAt(i)!, type.children[i].name)

  switch (type.typeId) {
    case arrow.Type.Struct: {
      const names = type.children.map((child) => child.name)
      if (new Set(names).size < names.length) {
        const repeated = names.find((n, i) => names.indexOf(n) !== i)
        return (index) => {
          if (!data.getValid(index)) return null
          throw new TypeError(
            `The STRUCT "${name}" repeats the field name "${repeated}", as row(1, 2) does. Name every field, as in {'a': 1, 'b': 2}.`,
          )
        }
      }
      const readers = names.map((_, i) => childReader(i))
      return (index) => {
        if (!data.getValid(index)) return null
        const struct: Record<string, unknown> = {}
        for (let i = 0; i < names.length; i++) {
          struct[names[i]] = readers[i](index)
        }
        return struct
      }
    }

    // Arrow holds a MAP as a list of { key, value } structs, which is also the
    // shape the driver returns for a MAP.
    case arrow.Type.Map:
    case arrow.Type.List: {
      const read = childReader(0)
      const offsets = data.valueOffsets
      return (index) =>
        data.getValid(index)
          ? readCells(read, offsets[index], offsets[index + 1])
          : null
    }

    case arrow.Type.FixedSizeList: {
      const read = childReader(0)
      const { listSize } = type as arrow.FixedSizeList
      return (index) =>
        data.getValid(index)
          ? readCells(read, index * listSize, (index + 1) * listSize)
          : null
    }

    case arrow.Type.Union: {
      const { typeIdToChildIndex, mode } = type as arrow.Union
      const readers = type.children.map((_, i) => childReader(i))
      const { typeIds, valueOffsets } = data
      if (mode === arrow.UnionMode.Dense) {
        return (index) =>
          readers[typeIdToChildIndex[typeIds[index]]](valueOffsets[index])
      }
      // DuckDB sends a sparse union, where every member has a slot for every
      // row and the member of a NULL row reads null.
      return (index) => readers[typeIdToChildIndex[typeIds[index]]](index)
    }

    case arrow.Type.Interval: {
      // DuckDB sends INTERVAL as Interval<MONTH_DAY_NANO>, which apache-arrow
      // 17 cannot read. Its getter reads one int32 per value, and Data.slice
      // steps 12 bytes per value where a value has 16. So this decodes each
      // value from the column's own buffer.
      const { buffer, byteOffset, byteLength } = data.values
      const bytes = new DataView(buffer, byteOffset, byteLength)
      return (index) => {
        if (!data.getValid(index)) return null
        const at = index * INTERVAL_BYTES
        return {
          months: bytes.getInt32(at, true),
          days: bytes.getInt32(at + 4, true),
          micros: Number(bytes.getBigInt64(at + 8, true) / NANOS_PER_MICRO),
        }
      }
    }

    case arrow.Type.Decimal: {
      const { scale } = type as arrow.Decimal
      return (index) => {
        const words = vector.get(index)
        return words === null ? null : decimalToJs(words, scale)
      }
    }

    case arrow.Type.Time:
      return (index) => {
        const micros = vector.get(index)
        return micros === null ? null : timeToString(Number(micros))
      }

    // Arrow reads a DATE or a TIMESTAMP of any unit as milliseconds since the
    // epoch, so a value below a millisecond is already truncated.
    case arrow.Type.Date:
    case arrow.Type.DateDay:
    case arrow.Type.DateMillisecond:
    case arrow.Type.Timestamp:
      return (index) => {
        const ms = vector.get(index)
        return ms === null ? null : new Date(ms)
      }

    // Arrow reads a BLOB or a BIT as a view on the bytes of the whole column. A
    // copy keeps each value alive on its own.
    case arrow.Type.Binary:
    case arrow.Type.LargeBinary:
    case arrow.Type.FixedSizeBinary:
      return (index) => {
        const bytes: ArrayBufferView | null = vector.get(index)
        return bytes === null
          ? null
          : new Uint8Array(
              bytes.buffer.slice(
                bytes.byteOffset,
                bytes.byteOffset + bytes.byteLength,
              ),
            )
      }

    // Arrow reads the remaining types DuckDB sends as the JS value the driver
    // returns: a number, a bigint, a boolean, a string, or null. DuckDB's ENUM
    // arrives as a dictionary of strings.
    default:
      return (index) => vector.get(index)
  }
}

function readCells(read: CellReader, begin: number, end: number): unknown[] {
  const cells: unknown[] = []
  for (let i = begin; i < end; i++) cells.push(read(i))
  return cells
}

/**
 * Arrow hands a DECIMAL as little-endian 32-bit words of a two's complement
 * integer. Scale 0 (HUGEINT arrives as DECIMAL(38, 0)) stays exact as bigint.
 */
function decimalToJs(words: Uint32Array, scale: number): bigint | number {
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
function timeToString(micros: number): string {
  const pad = (n: number, width = 2) => String(n).padStart(width, '0')
  const hours = Math.floor(micros / 3_600_000_000)
  const minutes = Math.floor(micros / 60_000_000) % 60
  const seconds = Math.floor(micros / 1_000_000) % 60
  const fraction = micros % 1_000_000
  const hms = `${pad(hours)}:${pad(minutes)}:${pad(seconds)}`
  return fraction === 0 ? hms : `${hms}.${pad(fraction, 6).replace(/0+$/, '')}`
}
