import { eq } from 'drizzle-orm';
import { createDatabase, createPool, type Database } from '../shared/database';
import { requireEnv } from '../shared/env';
// Through each module's public index.ts, not its internals — the
// boundary lint rejects deep imports across modules.
import { users } from '../modules/identity';
import { channels, generateStreamKey, hashStreamKey } from '../modules/channel';

export interface SeededChannel {
  userId: string;
  channelId: string;
  streamKey: string;
}

/**
 * Creates (or rotates the key of) a channel for local broadcasting.
 *
 * Re-runnable on purpose: the key is only ever printed once and cannot be
 * recovered from the hash, so "run it again" has to be the way you get a
 * new one.
 */
export async function seedChannel(
  db: Database,
  handle: string,
  slug: string,
): Promise<SeededChannel> {
  const existingUsers = await db.select().from(users).where(eq(users.handle, handle)).limit(1);
  const user =
    existingUsers.at(0) ?? (await db.insert(users).values({ handle }).returning()).at(0);
  if (!user) throw new Error('seed: failed to create user');

  const streamKey = generateStreamKey();
  const streamKeyHash = hashStreamKey(streamKey);

  const existingChannels = await db
    .select()
    .from(channels)
    .where(eq(channels.slug, slug))
    .limit(1);

  const existing = existingChannels.at(0);
  if (existing) {
    await db.update(channels).set({ streamKeyHash }).where(eq(channels.id, existing.id));
    return { userId: user.id, channelId: existing.id, streamKey };
  }

  const inserted = (
    await db.insert(channels).values({ userId: user.id, slug, streamKeyHash }).returning()
  ).at(0);
  if (!inserted) throw new Error('seed: failed to create channel');

  return { userId: user.id, channelId: inserted.id, streamKey };
}

async function main(): Promise<void> {
  const handle = process.argv[2] ?? 'douglas';
  const slug = process.argv[3] ?? handle;

  const pool = createPool(requireEnv('DATABASE_URL'));
  try {
    const result = await seedChannel(createDatabase(pool), handle, slug);
    console.log('');
    console.log(`  channel : ${slug} (${result.channelId})`);
    console.log(`  RTMP URL: rtmp://localhost:1935/live`);
    console.log(`  key     : ${result.streamKey}`);
    console.log('');
    console.log('  Paste the key into OBS. It is not stored and will not be shown again.');
    console.log('');
  } finally {
    await pool.end();
  }
}

if (require.main === module) {
  main().catch((err: unknown) => {
    console.error(err);
    process.exit(1);
  });
}
