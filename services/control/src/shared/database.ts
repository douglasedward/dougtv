import { Pool } from 'pg';
import { drizzle, type NodePgDatabase } from 'drizzle-orm/node-postgres';

/**
 * The Drizzle handle. Typed with an empty schema map on purpose: each
 * module imports its own tables directly, so a global schema registry
 * would hand every module a typed reference to every other module's
 * tables and quietly undo the boundary.
 */
export type Database = NodePgDatabase<Record<string, never>>;

export function createPool(url: string): Pool {
  return new Pool({
    connectionString: url,
    max: Number(process.env.DATABASE_POOL_MAX ?? 10),
    // Bounded so a saturated pool surfaces as an error rather than an
    // unbounded queue of waiting callers.
    connectionTimeoutMillis: 5_000,
  });
}

export function createDatabase(pool: Pool): Database {
  return drizzle(pool);
}
