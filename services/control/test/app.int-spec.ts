import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { AppModule } from '../src/app.module';
import { startPostgres, type TestDatabase } from './support/postgres';

/**
 * Boots the real AppModule, so it needs a real database: AppModule
 * imports DatabaseModule, whose provider reads DATABASE_URL at
 * construction. That is why this moved out of the unit suite when
 * persistence arrived — it was already an integration test, and calling
 * it one keeps `pnpm test` runnable without Docker.
 */
describe('control app', () => {
  let pg: TestDatabase;
  let app: INestApplication;

  beforeAll(async () => {
    pg = await startPostgres();
    // DatabaseModule's provider factory reads DATABASE_URL when the
    // module graph is instantiated by compile(), not when this file is
    // imported — so setting it here is early enough.
    process.env.DATABASE_URL = pg.url;

    const moduleRef = await Test.createTestingModule({ imports: [AppModule] }).compile();
    app = moduleRef.createNestApplication();
    await app.init();
  });

  afterAll(async () => {
    await app.close();
    await pg.stop();
  });

  it('reports liveness', async () => {
    const res = await request(app.getHttpServer()).get('/healthz');
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ status: 'ok' });
  });

  it('reports readiness', async () => {
    const res = await request(app.getHttpServer()).get('/readyz');
    expect(res.status).toBe(200);
    expect(res.body.status).toBe('ok');
  });
});
