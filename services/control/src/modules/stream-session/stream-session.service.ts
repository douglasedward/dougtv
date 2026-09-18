import { Inject, Injectable } from '@nestjs/common';
import { and, eq, isNull } from 'drizzle-orm';
import { DATABASE } from '../../shared/database.module';
import type { Database } from '../../shared/database';
import { sessions, type EndReason } from './schema';

@Injectable()
export class StreamSessionService {
  constructor(@Inject(DATABASE) private readonly db: Database) {}

  async start(channelId: string, ingestNode: string): Promise<string> {
    const [row] = await this.db
      .insert(sessions)
      .values({ channelId, ingestNode })
      .returning({ id: sessions.id });
    return row.id;
  }

  /**
   * Closes a live session. Idempotent by construction: the `isNull`
   * predicate means a second call matches no rows.
   *
   * `ingest` can reach this from both its read loop and its shutdown
   * path, and the first reason recorded is the true one — a later
   * server_shutdown must not overwrite the read_timeout that actually
   * ended the stream, nor blank the renditions it recorded.
   *
   * Renditions arrive here rather than at start() because the
   * transcoder is the only component that knows what it produced, and
   * its summary is the response to a client-streaming RPC — so it does
   * not exist until the stream ends.
   */
  async end(sessionId: string, reason: EndReason, renditions: string[] = []): Promise<void> {
    await this.db
      .update(sessions)
      .set({ endedAt: new Date(), endReason: reason, renditions })
      .where(and(eq(sessions.id, sessionId), isNull(sessions.endedAt)));
  }
}
