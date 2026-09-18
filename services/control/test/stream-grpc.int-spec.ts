import { dirname, join } from 'node:path';
import { credentials, loadPackageDefinition } from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { Test } from '@nestjs/testing';
import { Transport, type MicroserviceOptions } from '@nestjs/microservices';
import type { INestMicroservice } from '@nestjs/common';
import { eq } from 'drizzle-orm';
import { DATABASE, DatabaseModule, PG_POOL } from '../src/shared/database.module';
import { StreamSessionModule } from '../src/modules/stream-session';
import { sessions } from '../src/modules/stream-session/schema';
import { users } from '../src/modules/identity/schema';
import { channels } from '../src/modules/channel/schema';
import { generateStreamKey, hashStreamKey } from '../src/modules/channel/stream-key';
import { startPostgres, type TestDatabase } from './support/postgres';

const GRPC_URL = '127.0.0.1:50251';
const protoRoot = dirname(require.resolve('@dougtv/proto/package.json'));

/* eslint-disable @typescript-eslint/no-explicit-any */
function makeClient(): any {
  const definition = loadSync(join(protoRoot, 'dougtv/stream/v1/stream.proto'), {
    includeDirs: [protoRoot],
  });
  const pkg = loadPackageDefinition(definition) as any;
  return new pkg.dougtv.stream.v1.StreamService(GRPC_URL, credentials.createInsecure());
}

function call<T>(client: any, method: string, request: unknown): Promise<T> {
  return new Promise((resolve, reject) => {
    client[method](request, (err: unknown, res: T) => (err ? reject(err) : resolve(res)));
  });
}
/* eslint-enable @typescript-eslint/no-explicit-any */

describe('StreamService over gRPC', () => {
  let pg: TestDatabase;
  let app: INestMicroservice;
  let client: ReturnType<typeof makeClient>;
  let streamKey: string;
  let channelId: string;

  beforeAll(async () => {
    pg = await startPostgres();

    // DatabaseModule must be in the graph: overrideProvider replaces a
    // provider, it does not create one. Its factory never runs, because
    // the override is substituted before instantiation — which is what
    // keeps requireEnv('DATABASE_URL') from throwing here.
    const moduleRef = await Test.createTestingModule({
      imports: [DatabaseModule, StreamSessionModule],
    })
      .overrideProvider(DATABASE)
      .useValue(pg.db)
      .overrideProvider(PG_POOL)
      .useValue(pg.pool)
      .compile();

    app = moduleRef.createNestMicroservice<MicroserviceOptions>({
      transport: Transport.GRPC,
      options: {
        package: 'dougtv.stream.v1',
        protoPath: join(protoRoot, 'dougtv/stream/v1/stream.proto'),
        loader: { includeDirs: [protoRoot] },
        url: GRPC_URL,
      },
    });
    await app.listen();

    const [user] = await pg.db.insert(users).values({ handle: 'grpc-user' }).returning();
    streamKey = generateStreamKey();
    const [channel] = await pg.db
      .insert(channels)
      .values({ userId: user.id, slug: 'grpc-channel', streamKeyHash: hashStreamKey(streamKey) })
      .returning();
    channelId = channel.id;

    client = makeClient();
  });

  afterAll(async () => {
    await app.close();
    await pg.stop();
  });

  it('validates a good key', async () => {
    const res = await call<{ valid: boolean; channelId: string; channelSlug: string }>(
      client,
      'ValidateStreamKey',
      { streamKey },
    );
    expect(res).toEqual({ valid: true, channelId, channelSlug: 'grpc-channel' });
  });

  it('rejects a bad key without leaking why', async () => {
    const res = await call<{ valid: boolean; channelId: string; channelSlug: string }>(
      client,
      'ValidateStreamKey',
      { streamKey: generateStreamKey() },
    );
    expect(res).toEqual({ valid: false, channelId: '', channelSlug: '' });
  });

  it('answers well inside the 200ms budget', async () => {
    const started = process.hrtime.bigint();
    await call(client, 'ValidateStreamKey', { streamKey });
    const elapsedMs = Number(process.hrtime.bigint() - started) / 1e6;

    // Generous on purpose: this asserts the shape of the work (one
    // indexed lookup, no KDF), not the speed of the CI runner.
    expect(elapsedMs).toBeLessThan(200);
  });

  it('starts and ends a session', async () => {
    const { sessionId } = await call<{ sessionId: string }>(client, 'StartSession', {
      channelId,
      ingestNode: 'ingest-test',
    });
    expect(sessionId).toMatch(/^[0-9a-f-]{36}$/);

    await expect(
      call(client, 'EndSession', { sessionId, reason: 'END_REASON_IDLE_TIMEOUT' }),
    ).resolves.toEqual({});
  });

  it('persists renditions sent on EndSession', async () => {
    const { sessionId } = await call<{ sessionId: string }>(client, 'StartSession', {
      channelId,
      ingestNode: 'ingest-test',
    });

    await call(client, 'EndSession', {
      sessionId,
      reason: 'END_REASON_PUBLISHER_DISCONNECTED',
      renditions: ['1080p', '720p', '480p'],
    });

    const [row] = await pg.db.select().from(sessions).where(eq(sessions.id, sessionId));
    expect(row.renditions).toEqual(['1080p', '720p', '480p']);
  });
});
