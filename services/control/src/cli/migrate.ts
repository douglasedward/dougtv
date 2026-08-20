import { join } from 'node:path';
import { migrate } from 'drizzle-orm/node-postgres/migrator';
import { createDatabase, createPool, type Database } from '../shared/database';
import { requireEnv } from '../shared/env';

const MIGRATIONS_FOLDER = join(__dirname, '..', '..', 'drizzle');

export async function runMigrations(db: Database): Promise<void> {
  await migrate(db, { migrationsFolder: MIGRATIONS_FOLDER });
}

async function main(): Promise<void> {
  const pool = createPool(requireEnv('DATABASE_URL'));
  try {
    await runMigrations(createDatabase(pool));
    console.log('migrations applied');
  } finally {
    await pool.end();
  }
}

// Only run when invoked directly, so the test harness can import
// runMigrations without starting a process that calls process.exit.
if (require.main === module) {
  main().catch((err: unknown) => {
    console.error(err);
    process.exit(1);
  });
}
