import { PostgreSqlContainer, type StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { createDatabase, createPool, type Database } from '../../src/shared/database';
import { runMigrations } from '../../src/cli/migrate';
import type { Pool } from 'pg';

export interface TestDatabase {
  db: Database;
  pool: Pool;
  url: string;
  stop: () => Promise<void>;
}

/**
 * Starts a real Postgres, applies the committed migrations, and hands
 * back a Drizzle handle. Real infrastructure rather than a mock: a mocked
 * database encodes beliefs about Postgres, and discovering those beliefs
 * are wrong is the point of an integration test.
 */
export async function startPostgres(): Promise<TestDatabase> {
  const container: StartedPostgreSqlContainer = await new PostgreSqlContainer(
    'postgres:16-alpine',
  ).start();

  const url = container.getConnectionUri();
  const pool = createPool(url);
  const db = createDatabase(pool);
  await runMigrations(db);

  return {
    db,
    pool,
    url,
    stop: async (): Promise<void> => {
      // A Nest app in the same test owns this pool too: closing it runs
      // DatabaseModule's shutdown hook, which ends the pool. Ending it
      // twice throws, so the harness checks rather than assuming it is
      // the only owner.
      if (!pool.ended) {
        await pool.end();
      }
      await container.stop();
    },
  };
}
