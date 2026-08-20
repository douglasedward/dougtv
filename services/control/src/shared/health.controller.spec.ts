import { ServiceUnavailableException } from '@nestjs/common';
import type { Pool } from 'pg';
import { HealthController } from './health.controller';

function poolThat(behaviour: 'works' | 'fails'): Pool {
  return {
    query: (): Promise<unknown> =>
      behaviour === 'works'
        ? Promise.resolve({ rows: [{ '?column?': 1 }] })
        : Promise.reject(new Error('ECONNREFUSED')),
  } as unknown as Pool;
}

describe('HealthController', () => {
  it('reports liveness without touching the database', () => {
    // A pool that would throw if used at all. Liveness must never depend
    // on anything external, or a database blip has the kubelet restart
    // every healthy pod.
    const explodingPool = {
      query: (): never => {
        throw new Error('liveness must not query');
      },
    } as unknown as Pool;

    expect(new HealthController(explodingPool).liveness()).toEqual({ status: 'ok' });
  });

  it('reports readiness when Postgres answers', async () => {
    await expect(new HealthController(poolThat('works')).readiness()).resolves.toEqual({
      status: 'ok',
      checks: { postgres: 'ok' },
    });
  });

  it('fails readiness when Postgres does not answer', async () => {
    await expect(new HealthController(poolThat('fails')).readiness()).rejects.toBeInstanceOf(
      ServiceUnavailableException,
    );
  });
});
