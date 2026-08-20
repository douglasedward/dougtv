import { Controller, Get, Inject, ServiceUnavailableException } from '@nestjs/common';
import type { Pool } from 'pg';
import { PG_POOL } from './database.module';

/** Below the readiness probe's own timeoutSeconds (2s) in the manifest. */
const CHECK_TIMEOUT_MS = 1_000;

@Controller()
export class HealthController {
  constructor(@Inject(PG_POOL) private readonly pool: Pool) {}

  /**
   * Liveness answers "is this process wedged" and must never depend on
   * anything external. If it checked Postgres, a database blip would
   * make the kubelet restart every healthy replica at once — turning a
   * dependency incident into an outage.
   */
  @Get('healthz')
  liveness(): { status: string } {
    return { status: 'ok' };
  }

  @Get('readyz')
  async readiness(): Promise<{ status: string; checks: Record<string, string> }> {
    try {
      await withTimeout(this.pool.query('SELECT 1'), CHECK_TIMEOUT_MS);
    } catch {
      throw new ServiceUnavailableException({
        status: 'degraded',
        checks: { postgres: 'unreachable' },
      });
    }
    return { status: 'ok', checks: { postgres: 'ok' } };
  }
}

async function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error('health check timed out')), ms);
      }),
    ]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}
