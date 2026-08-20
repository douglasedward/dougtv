import { Global, Inject, Module, type OnApplicationShutdown } from '@nestjs/common';
import { Pool } from 'pg';
import { createDatabase, createPool, type Database } from './database';
import { requireEnv } from './env';

export const PG_POOL = 'PG_POOL';
export const DATABASE = 'DATABASE';

/**
 * Global so modules can inject DATABASE without importing this module and
 * without any module importing another module's persistence wiring.
 */
@Global()
@Module({
  providers: [
    { provide: PG_POOL, useFactory: (): Pool => createPool(requireEnv('DATABASE_URL')) },
    {
      provide: DATABASE,
      inject: [PG_POOL],
      useFactory: (pool: Pool): Database => createDatabase(pool),
    },
  ],
  exports: [PG_POOL, DATABASE],
})
export class DatabaseModule implements OnApplicationShutdown {
  constructor(@Inject(PG_POOL) private readonly pool: Pool) {}

  async onApplicationShutdown(): Promise<void> {
    await this.pool.end();
  }
}
