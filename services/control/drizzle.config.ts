import { defineConfig } from 'drizzle-kit';

export default defineConfig({
  // Glob, so a module's tables are declared in that module's directory
  // and nowhere else.
  schema: './src/modules/*/schema.ts',
  out: './drizzle',
  dialect: 'postgresql',
  // Without schemaFilter, drizzle-kit only introspects "public" and will
  // generate a drop for every table it cannot see.
  schemaFilter: ['identity', 'channel', 'stream_session'],
  dbCredentials: { url: process.env.DATABASE_URL ?? '' },
});
