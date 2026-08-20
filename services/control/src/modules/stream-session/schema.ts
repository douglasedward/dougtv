import { jsonb, pgSchema, text, timestamp, uuid } from 'drizzle-orm/pg-core';

/**
 * Why a session stopped. Mirrors dougtv.stream.v1.EndReason; the
 * controller in this module is the only place the two are mapped.
 */
export type EndReason =
  | 'publisher_disconnected'
  | 'idle_timeout'
  | 'read_timeout'
  | 'downstream_failure'
  | 'server_shutdown';

export const streamSessionSchema = pgSchema('stream_session');

export const sessions = streamSessionSchema.table('sessions', {
  id: uuid('id').primaryKey().defaultRandom(),

  /** No cross-schema FK to channel.channels, for the reason in channel/schema.ts. */
  channelId: uuid('channel_id').notNull(),

  /** Which ingest pod held the publisher. Useful when one node misbehaves. */
  ingestNode: text('ingest_node').notNull(),

  startedAt: timestamp('started_at', { withTimezone: true }).notNull().defaultNow(),

  /** Null while the session is live. */
  endedAt: timestamp('ended_at', { withTimezone: true }),

  /**
   * Populated by Phase 1b when the transcoder reports its ladder. Empty
   * in 1a — the column exists now so 1b is a data change, not a
   * migration against a live table.
   */
  renditions: jsonb('renditions').$type<string[]>().notNull().default([]),

  endReason: text('end_reason').$type<EndReason>(),
});

export type Session = typeof sessions.$inferSelect;
