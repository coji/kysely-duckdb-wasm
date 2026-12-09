import * as arrow from 'apache-arrow'

type CellReader = (index: number) => unknown
type ValueConverter = (value: unknown, field: arrow.Field) => unknown

const INTERVAL_BYTES = 16
const NANOS_PER_MICRO = 1000n

/**
 * Reads every cell of one result column when the column holds an INTERVAL, at
 * the top level or inside STRUCT, LIST, ARRAY, MAP or UNION values. Returns
 * undefined for every other column.
 *
 * DuckDB sends INTERVAL as Arrow Interval<MONTH_DAY_NANO>. duckdb-wasm depends
 * on apache-arrow 17, which cannot read that type. Its getter reads one int32
 * per value, and Data.slice steps 12 bytes per value where a value has 16. So
 * this function decodes each value from the column's own buffer and walks
 * nested values by index. It never uses a value that Arrow read or sliced on
 * the way to an INTERVAL.
 */
export function readIntervalColumn(
  result: arrow.Table | arrow.RecordBatch,
  columnIndex: number,
  convert: ValueConverter,
): unknown[] | undefined {
  const field = result.schema.fields[columnIndex]
  if (!holdsInterval(field.type)) return undefined
  const batches = 'batches' in result ? result.batches : [result]
  // apache-arrow 17 gives a 0-row batch's nested Data no children, and it
  // has no cells to read anyway.
  return batches.flatMap((batch) =>
    batch.numRows === 0
      ? []
      : readCells(
          cellReader(batch.getChildAt(columnIndex)!, field, convert),
          0,
          batch.numRows,
        ),
  )
}

function holdsInterval(type: arrow.DataType): boolean {
  switch (type.typeId) {
    case arrow.Type.Interval:
      return true
    case arrow.Type.Struct:
    case arrow.Type.List:
    case arrow.Type.FixedSizeList:
    case arrow.Type.Map:
    case arrow.Type.Union:
      return type.children.some((child) => holdsInterval(child.type))
    default:
      return false
  }
}

function readCells(read: CellReader, begin: number, end: number): unknown[] {
  const cells: unknown[] = []
  for (let i = begin; i < end; i++) cells.push(read(i))
  return cells
}

/** `vector` must have a single chunk, as a column of one RecordBatch has. */
function cellReader(
  vector: arrow.Vector,
  field: arrow.Field,
  convert: ValueConverter,
): CellReader {
  const type: arrow.DataType = field.type
  const data = vector.data[0]
  const readWithArrow: CellReader = (index) => convert(vector.get(index), field)
  const childReader = (i: number) =>
    cellReader(vector.getChildAt(i)!, type.children[i], convert)

  if (holdsInterval(type)) {
    switch (type.typeId) {
      case arrow.Type.Interval: {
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
      case arrow.Type.Struct: {
        const names = type.children.map((child) => child.name)
        // A struct without field names, such as row(1, 2), repeats the empty
        // name, so an object would keep only its last field. The driver's own
        // STRUCT conversion throws on it.
        if (new Set(names).size < names.length) break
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
      // Arrow holds a MAP as a list of { key, value } structs, which is also
      // the shape the driver returns for a MAP.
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
        // DuckDB sends a sparse union, where every member has a slot for
        // every row.
        const { typeIdToChildIndex } = type as arrow.Union
        const readers = type.children.map((member, i) =>
          holdsInterval(member.type) ? childReader(i) : readWithArrow,
        )
        return (index) =>
          readers[typeIdToChildIndex[data.typeIds[index]]](index)
      }
    }
  }
  return readWithArrow
}
