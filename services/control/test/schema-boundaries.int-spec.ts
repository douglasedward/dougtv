import { sql } from 'drizzle-orm';
import { startPostgres, type TestDatabase } from './support/postgres';

const MODULE_SCHEMAS = ['identity', 'channel', 'stream_session'];

describe('module schema boundaries', () => {
  let pg: TestDatabase;

  beforeAll(async () => {
    pg = await startPostgres();
  });

  afterAll(async () => {
    await pg.stop();
  });

  /**
   * The rule this guards: schema per module, no cross-schema foreign
   * keys, no cross-module joins. A cross-schema FK is what turns a later
   * extraction of a module into a rewrite instead of a migration, and it
   * is a single convenient line to add during review fatigue. Make the
   * build the thing that refuses.
   */
  it('has no foreign key crossing a module schema', async () => {
    const result = await pg.db.execute(sql`
      SELECT
        tc.table_schema     AS from_schema,
        tc.table_name       AS from_table,
        tc.constraint_name  AS constraint_name,
        ccu.table_schema    AS to_schema,
        ccu.table_name      AS to_table
      FROM information_schema.table_constraints tc
      JOIN information_schema.constraint_column_usage ccu
        ON tc.constraint_name = ccu.constraint_name
       AND tc.table_schema    = ccu.constraint_schema
      WHERE tc.constraint_type = 'FOREIGN KEY'
        AND tc.table_schema  <> ccu.table_schema
    `);

    expect(result.rows).toEqual([]);
  });

  it('created every module schema', async () => {
    const result = await pg.db.execute(sql`
      SELECT schema_name FROM information_schema.schemata
      WHERE schema_name = ANY(${sql.raw(`ARRAY['${MODULE_SCHEMAS.join("','")}']`)})
    `);

    expect(result.rows).toHaveLength(MODULE_SCHEMAS.length);
  });

  it('put no module table in public', async () => {
    const result = await pg.db.execute(sql`
      SELECT table_name FROM information_schema.tables
      WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
        AND table_name <> '__drizzle_migrations'
    `);

    expect(result.rows).toEqual([]);
  });
});
