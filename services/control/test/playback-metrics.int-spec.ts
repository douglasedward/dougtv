import request from 'supertest';
import { Test } from '@nestjs/testing';
import type { INestApplication } from '@nestjs/common';
import { AppModule } from '../src/app.module';
import { startPostgres, type TestDatabase } from './support/postgres';

describe('POST /api/v1/playback-metrics', () => {
  let pg: TestDatabase;
  let app: INestApplication;

  beforeAll(async () => {
    pg = await startPostgres();
    process.env.DATABASE_URL = pg.url;

    const moduleRef = await Test.createTestingModule({ imports: [AppModule] }).compile();
    app = moduleRef.createNestApplication();
    await app.init();
  });

  afterAll(async () => {
    await app.close();
    await pg.stop();
  });

  it('accepts a well-formed report', async () => {
    await request(app.getHttpServer())
      .post('/api/v1/playback-metrics')
      .send({ channelSlug: 'demo', latencySeconds: 7.2, bufferSeconds: 4.8, rendition: '720p' })
      .expect(204);
  });

  it('rejects a malformed one', async () => {
    await request(app.getHttpServer())
      .post('/api/v1/playback-metrics')
      .send({ channelSlug: 'demo', latencySeconds: 'quite fast' })
      .expect(400);
  });

  it('rejects an absurd latency', async () => {
    await request(app.getHttpServer())
      .post('/api/v1/playback-metrics')
      .send({ channelSlug: 'demo', latencySeconds: 1e9 })
      .expect(400);
  });
});
