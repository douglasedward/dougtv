import { users } from '../src/modules/identity/schema';
import { channels } from '../src/modules/channel/schema';
import { generateStreamKey, hashStreamKey } from '../src/modules/channel/stream-key';
import { ChannelService } from '../src/modules/channel/channel.service';
import { startPostgres, type TestDatabase } from './support/postgres';

describe('ChannelService.validateStreamKey', () => {
  let pg: TestDatabase;
  let service: ChannelService;
  let streamKey: string;
  let channelId: string;

  beforeAll(async () => {
    pg = await startPostgres();
    service = new ChannelService(pg.db);

    const [user] = await pg.db.insert(users).values({ handle: 'broadcaster' }).returning();
    streamKey = generateStreamKey();
    const [channel] = await pg.db
      .insert(channels)
      .values({
        userId: user.id,
        slug: 'broadcaster',
        streamKeyHash: hashStreamKey(streamKey),
      })
      .returning();
    channelId = channel.id;
  });

  afterAll(async () => {
    await pg.stop();
  });

  it('resolves a valid key to its channel', async () => {
    await expect(service.validateStreamKey(streamKey)).resolves.toEqual({
      channelId,
      slug: 'broadcaster',
    });
  });

  it('returns null for an unknown key', async () => {
    await expect(service.validateStreamKey(generateStreamKey())).resolves.toBeNull();
  });

  it('returns null for an empty key rather than querying', async () => {
    await expect(service.validateStreamKey('')).resolves.toBeNull();
  });

  it('does not store the key itself anywhere', async () => {
    const rows = await pg.db.select().from(channels);
    for (const row of rows) {
      expect(row.streamKeyHash).not.toBe(streamKey);
      expect(row.streamKeyHash).toMatch(/^[0-9a-f]{64}$/);
    }
  });
});
