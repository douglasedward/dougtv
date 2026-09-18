import { eq } from 'drizzle-orm';
import { sessions } from '../src/modules/stream-session/schema';
import { StreamSessionService } from '../src/modules/stream-session/stream-session.service';
import { startPostgres, type TestDatabase } from './support/postgres';

const CHANNEL_ID = '11111111-1111-4111-8111-111111111111';

describe('StreamSessionService', () => {
  let pg: TestDatabase;
  let service: StreamSessionService;

  beforeAll(async () => {
    pg = await startPostgres();
    service = new StreamSessionService(pg.db);
  });

  afterAll(async () => {
    await pg.stop();
  });

  it('opens a session that is live until ended', async () => {
    const id = await service.start(CHANNEL_ID, 'ingest-0');

    const [row] = await pg.db.select().from(sessions).where(eq(sessions.id, id));
    expect(row.channelId).toBe(CHANNEL_ID);
    expect(row.ingestNode).toBe('ingest-0');
    expect(row.startedAt).toBeInstanceOf(Date);
    expect(row.endedAt).toBeNull();
    expect(row.endReason).toBeNull();
    expect(row.renditions).toEqual([]);
  });

  it('closes a session with a reason', async () => {
    const id = await service.start(CHANNEL_ID, 'ingest-0');
    await service.end(id, 'publisher_disconnected');

    const [row] = await pg.db.select().from(sessions).where(eq(sessions.id, id));
    expect(row.endedAt).toBeInstanceOf(Date);
    expect(row.endReason).toBe('publisher_disconnected');
  });

  it('is idempotent on end — a second call does not move endedAt', async () => {
    const id = await service.start(CHANNEL_ID, 'ingest-0');
    await service.end(id, 'idle_timeout');
    const [first] = await pg.db.select().from(sessions).where(eq(sessions.id, id));

    await service.end(id, 'server_shutdown');
    const [second] = await pg.db.select().from(sessions).where(eq(sessions.id, id));

    expect(second.endedAt).toEqual(first.endedAt);
    expect(second.endReason).toBe('idle_timeout');
  });

  it('ignores an unknown session id rather than throwing', async () => {
    await expect(
      service.end('22222222-2222-4222-8222-222222222222', 'server_shutdown'),
    ).resolves.toBeUndefined();
  });

  it('records the renditions the transcoder produced', async () => {
    const id = await service.start(CHANNEL_ID, 'ingest-0');

    await service.end(id, 'publisher_disconnected', ['1080p', '720p', '480p']);

    const [row] = await pg.db.select().from(sessions).where(eq(sessions.id, id));
    expect(row.renditions).toEqual(['1080p', '720p', '480p']);
    expect(row.endReason).toBe('publisher_disconnected');
  });

  it('leaves renditions empty when the session never reached the transcoder', async () => {
    const id = await service.start(CHANNEL_ID, 'ingest-0');

    // A downstream failure before the first segment, or a session that
    // ended before the summary arrived. The column stays [] rather
    // than becoming null, so consumers never branch on two empties.
    await service.end(id, 'downstream_failure');

    const [row] = await pg.db.select().from(sessions).where(eq(sessions.id, id));
    expect(row.renditions).toEqual([]);
  });

  it('does not overwrite renditions on a second end', async () => {
    const id = await service.start(CHANNEL_ID, 'ingest-0');
    await service.end(id, 'read_timeout', ['1080p']);

    // The isNull(endedAt) predicate makes end() idempotent; a racing
    // shutdown path must not blank what the real ending recorded.
    await service.end(id, 'server_shutdown', []);

    const [row] = await pg.db.select().from(sessions).where(eq(sessions.id, id));
    expect(row.renditions).toEqual(['1080p']);
    expect(row.endReason).toBe('read_timeout');
  });
});
