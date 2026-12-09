export default {
  optimizeDeps: { exclude: ['@duckdb/duckdb-wasm'] },
  server: { fs: { strict: false } },
}
