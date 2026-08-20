import { Inject, Injectable } from '@nestjs/common';
import { eq } from 'drizzle-orm';
import { DATABASE } from '../../shared/database.module';
import type { Database } from '../../shared/database';
import { channels } from './schema';
import { hashStreamKey } from './stream-key';

export interface ResolvedChannel {
  channelId: string;
  slug: string;
}

@Injectable()
export class ChannelService {
  constructor(@Inject(DATABASE) private readonly db: Database) {}

  /**
   * Resolves a stream key to its channel, or null if no channel owns it.
   *
   * Lookup is a unique-index probe on the hash, so it is a single
   * indexed read — which is what keeps `ingest`'s 200 ms budget
   * comfortable rather than tight.
   */
  async validateStreamKey(streamKey: string): Promise<ResolvedChannel | null> {
    if (streamKey === '') {
      return null;
    }

    const rows = await this.db
      .select({ id: channels.id, slug: channels.slug })
      .from(channels)
      .where(eq(channels.streamKeyHash, hashStreamKey(streamKey)))
      .limit(1);

    const row = rows.at(0);
    return row ? { channelId: row.id, slug: row.slug } : null;
  }
}
