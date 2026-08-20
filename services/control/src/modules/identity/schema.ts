import { pgSchema, text, timestamp, uuid } from 'drizzle-orm/pg-core';

/**
 * One Postgres schema per module. This is what keeps a later extraction a
 * migration rather than a rewrite.
 */
export const identitySchema = pgSchema('identity');

export const users = identitySchema.table('users', {
  id: uuid('id').primaryKey().defaultRandom(),
  handle: text('handle').notNull().unique(),
  createdAt: timestamp('created_at', { withTimezone: true }).notNull().defaultNow(),
});

export type User = typeof users.$inferSelect;
export type NewUser = typeof users.$inferInsert;
