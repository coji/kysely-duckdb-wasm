import type { SelectQueryBuilder, Simplify } from 'kysely'
import { Kysely, sql } from 'kysely'

const IDENTIFIER_RE = /^[A-Za-z_][A-Za-z0-9_]*$/

/** Row type produced by a select query builder. */
export type CompiledQuerySchema<T> =
  T extends SelectQueryBuilder<any, any, infer O> ? Simplify<O> : never

/**
 * @alpha
 * Kysely extension methods.
 */
export class KyselyDuckDbExtension<DB> extends Kysely<DB> {
  /**
   * @param tables selectQueries for CTAS.
   * @returns This instance, typed with the new tables.
   * @throws If any name does not match `^[A-Za-z_][A-Za-z0-9_]*$`. No table is created then.
   * @example
   * ```ts
   * const db = new KyselyDuckDbExtension<{
   *   users: {
   *     id: number;
   *     name: string;
   *   };
   * };
   * const db2 = await db.createTablesAsSelect({
   *    userNames: db.selectFrom('users').select(['name']),
   * });
   *
   * // db2 is now a Kysely instance with CTAS tables.
   * console.log(db2.selectFrom('userNames').selectAll().execute());
   * ```
   */
  public async createTablesAsSelect<
    T extends Record<string, SelectQueryBuilder<DB, keyof DB, unknown>>,
  >(
    tables: T,
  ): Promise<
    KyselyDuckDbExtension<DB & { [K in keyof T]: CompiledQuerySchema<T[K]> }>
  > {
    const names = Object.keys(tables)
    const invalid = names.find((name) => !IDENTIFIER_RE.test(name))
    if (invalid !== undefined) {
      throw new Error(
        `Invalid table name: ${invalid}. Names must match ${IDENTIFIER_RE.source}`,
      )
    }

    for (const name of names) {
      const ctas = sql`CREATE TABLE ${sql.id(name)} AS (${tables[name]})`
      await this.executeQuery(ctas.compile(this))
    }

    return this as KyselyDuckDbExtension<
      DB & { [K in keyof T]: CompiledQuerySchema<T[K]> }
    >
  }
}
