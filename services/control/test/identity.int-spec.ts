import { sql } from 'drizzle-orm';
import { users } from '../src/modules/identity/schema';
import { startPostgres, type TestDatabase } from './support/postgres';

describe('identity schema', () => {
  let pg: TestDatabase;

  beforeAll(async () => {
    pg = await startPostgres();
  });

  afterAll(async () => {
    await pg.stop();
  });

  it('creates the identity schema, not public', async () => {
    const result = await pg.db.execute(
      sql`SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'identity'`,
    );
    expect(result.rows).toHaveLength(1);
  });

  it('round-trips a user', async () => {
    const [inserted] = await pg.db.insert(users).values({ handle: 'douglas' }).returning();

    expect(inserted.id).toMatch(/^[0-9a-f-]{36}$/);
    expect(inserted.handle).toBe('douglas');
    expect(inserted.createdAt).toBeInstanceOf(Date);
  });

  it('rejects a duplicate handle', async () => {
    await pg.db.insert(users).values({ handle: 'taken' });
    await expect(pg.db.insert(users).values({ handle: 'taken' })).rejects.toThrow();
  });
});
