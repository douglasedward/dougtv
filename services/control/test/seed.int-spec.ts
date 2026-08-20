import { eq } from 'drizzle-orm';
import { channels } from '../src/modules/channel/schema';
import { hashStreamKey } from '../src/modules/channel/stream-key';
import { seedChannel } from '../src/cli/seed';
import { startPostgres, type TestDatabase } from './support/postgres';

describe('seedChannel', () => {
  let pg: TestDatabase;

  beforeAll(async () => {
    pg = await startPostgres();
  });

  afterAll(async () => {
    await pg.stop();
  });

  it('creates a user and channel and returns a usable key', async () => {
    const result = await seedChannel(pg.db, 'douglas', 'douglas');

    expect(result.streamKey).toMatch(/^dtv_[A-Za-z0-9_-]{43}$/);

    const [channel] = await pg.db
      .select()
      .from(channels)
      .where(eq(channels.id, result.channelId));

    expect(channel.slug).toBe('douglas');
    expect(channel.userId).toBe(result.userId);
    expect(channel.streamKeyHash).toBe(hashStreamKey(result.streamKey));
  });

  it('is re-runnable — a second seed of the same slug rotates the key', async () => {
    const first = await seedChannel(pg.db, 'rotate', 'rotate');
    const second = await seedChannel(pg.db, 'rotate', 'rotate');

    expect(second.channelId).toBe(first.channelId);
    expect(second.streamKey).not.toBe(first.streamKey);

    const [channel] = await pg.db
      .select()
      .from(channels)
      .where(eq(channels.id, first.channelId));
    expect(channel.streamKeyHash).toBe(hashStreamKey(second.streamKey));
  });
});
