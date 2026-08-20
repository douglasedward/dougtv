import { pgSchema, text, timestamp, uuid } from 'drizzle-orm/pg-core';

export const channelSchema = pgSchema('channel');

export const channels = channelSchema.table('channels', {
  id: uuid('id').primaryKey().defaultRandom(),

  /**
   * Deliberately NOT a foreign key to identity.users.
   *
   * A cross-schema foreign key is what turns a later extraction of this
   * module into a rewrite instead of a migration. The reference is
   * enforced by the application, and test/schema-boundaries.int-spec.ts
   * fails the build if anyone adds the constraint.
   */
  userId: uuid('user_id').notNull(),

  slug: text('slug').notNull().unique(),

  /** SHA-256 hex of the stream key. The key itself is never stored. */
  streamKeyHash: text('stream_key_hash').notNull().unique(),

  createdAt: timestamp('created_at', { withTimezone: true }).notNull().defaultNow(),
});

export type Channel = typeof channels.$inferSelect;
export type NewChannel = typeof channels.$inferInsert;
