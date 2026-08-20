# Phase 1a — Ingest and Control Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stand up a hand-rolled RTMP server that authenticates publishers against `control`, records their sessions in Postgres, and feeds decoded frames into a bounded buffer with a documented drop policy — everything on the live path up to, but not including, transcoding.

**Architecture:** `services/edge/ingest` is a new Go service built from the Phase 0 instrumentation template. It implements RTMP publish-side from the specification: handshake, chunk stream assembly, AMF0 command decoding, and FLV tag reassembly. On the `publish` command it calls `control` over gRPC to validate the stream key, with a 200 ms budget and a fail-closed direction, then opens a session row. Decoded frames go into a bounded channel behind a `Sink` interface; Phase 1b replaces the discard sink with the gRPC transcoder client. `services/control` gains Drizzle with one Postgres schema per module, a migration workflow, a gRPC server, and OpenTelemetry initialisation it has never had.

**Tech Stack:** Go 1.26, NestJS 11 / Node 22, pnpm 9.15.0 workspaces, Turborepo, Drizzle ORM + drizzle-kit, Postgres 16, buf v2 + protobuf, gRPC (grpc-go, @grpc/grpc-js), testcontainers, OpenTelemetry (Go SDK + Node SDK), Docker, k3d/k3s, kustomize, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-08-20-phase-1-media-pipeline-design.md`

## Global Constraints

- **Go version:** `1.26` in `go.mod`. Docker builds use `golang:1.26-alpine`.
- **Node version:** `>=22`. Package manager is pinned: `pnpm@9.15.0`. `--legacy` is a pnpm 10 flag and is rejected by 9.15.0.
- **Go module path:** `github.com/douglasedward/dougtv`. Shared libraries import as `github.com/douglasedward/dougtv/packages/go/<name>`.
- **npm scope:** `@dougtv/*`. All workspace packages are `"private": true`.
- **Every Go service must** initialise telemetry, expose `/healthz` and `/readyz`, and register a graceful-shutdown sequence. Template: `services/edge/ws-gateway/cmd/ws-gateway/main.go`.
- **Liveness never depends on anything external.** Readiness may; liveness may not.
- **No unbounded queues.** Every buffer declares a capacity and a documented policy for what happens when it fills.
- **Single writer per store.** Postgres is written only by `control`. `ingest` reaches Postgres exclusively through `control`'s gRPC surface — it gets no database credentials.
- **Every synchronous dependency declares a timeout, a breaker, and a failure direction.** `ingest → control` key validation: **200 ms, fail closed**.
- **Integration tests use real infrastructure** (testcontainers), not mocks.
- **Schema per module, no cross-schema foreign keys, no cross-module joins.**
- **Stream keys are hashed with SHA-256, never with a password KDF.** A 32-byte random bearer token has no dictionary to attack, and argon2 would consume most of the 200 ms budget on every publish.
- **All containers run as non-root.** Go services use `gcr.io/distroless/static-debian12:nonroot` with numeric `USER 65532:65532` — a name cannot be resolved by the kubelet's non-root check.
- **`buf` is a workspace devDependency** (`@bufbuild/buf` in `packages/proto`), never a system tool. Any binary a pnpm script invokes must be a declared dependency.
- **Commit after every task.** Conventional Commits (`feat:`, `fix:`, `chore:`, `docs:`, `refactor:`, `test:`, `ci:`). No `Co-Authored-By` trailers, no tool-attribution footers.

## Plan-level deviations from the spec, requiring sign-off

**1. The handshake implements the simple variant only, not digest.**

Spec §2.2 says "C0/C1/C2, simple and digest variants". This plan implements the simple handshake and verifies it against captured bytes from real OBS and ffmpeg sessions.

Rationale: the digest (complex) handshake exists because Flash Player required HMAC-signed handshakes. OBS's RTMP output and ffmpeg's FLV muxer both interoperate with a simple `S1`/`S2` echo, and the spec's own stated target for the hand-roll is "OBS and `ffmpeg -f flv` both publish reliably", not specification completeness. Implementing HMAC-SHA256 digest validation against a client that never checks it is unapplied work.

Task 11 captures real C1 bytes as a fixture, so if a future encoder does demand digest, the failure is a decode test away rather than a mystery.

**2. `transcoder` is not built here, so the pipeline terminates in a discard sink.**

The bounded buffer, its capacity, its drop-to-keyframe policy, and its metrics are all built and tested in Task 16 behind a `Sink` interface. Phase 1b substitutes the gRPC client. This is what makes the 1a exit criterion — "the drop counter is observable under a deliberately stalled consumer" — measurable without a transcoder existing.

---

## File Structure

After Phase 1a:

```
packages/proto/
  dougtv/stream/v1/stream.proto        # NEW — ValidateStreamKey, StartSession, EndSession
  gen/go/dougtv/stream/v1/*.pb.go      # NEW — generated
  gen/ts/dougtv/stream/v1/*_pb.ts      # NEW — generated
  package.json                          # MODIFIED — ship .proto files, not just gen/ts

services/control/
  drizzle.config.ts                     # NEW — drizzle-kit config
  drizzle/0000_*.sql                    # NEW — generated, reviewed, committed
  src/
    telemetry.ts                        # NEW — OTel Node SDK, imported first
    main.ts                             # MODIFIED — hybrid app, gRPC microservice
    app.module.ts                       # MODIFIED — DatabaseModule
    shared/
      env.ts                            # NEW — requireEnv
      database.ts                       # NEW — pool + drizzle factory
      database.module.ts                # NEW — @Global provider, closes pool on shutdown
      health.controller.ts              # MODIFIED — readiness checks Postgres
    modules/
      identity/{schema.ts,identity.module.ts,index.ts}
      channel/
        schema.ts                       # NEW — channel.channels
        stream-key.ts                   # NEW — generate + hash
        channel.service.ts              # NEW — validateStreamKey
        channel.module.ts               # MODIFIED
        index.ts                        # MODIFIED — exports ChannelService
      stream-session/
        schema.ts                       # NEW — stream_session.sessions
        stream-session.service.ts       # NEW — start/end
        stream.grpc.controller.ts       # NEW — the three RPCs
        stream-session.module.ts        # MODIFIED
        index.ts                        # MODIFIED
    cli/seed.ts                         # NEW — creates user + channel, prints key once
  test/
    schema-boundaries.int-spec.ts       # NEW — no cross-schema FKs
    channel.int-spec.ts                 # NEW
    stream-session.int-spec.ts          # NEW
    support/postgres.ts                 # NEW — testcontainers harness
  jest.integration.config.js            # NEW

services/edge/ingest/                   # NEW SERVICE
  Dockerfile
  cmd/ingest/main.go
  internal/config/config.go
  internal/amf/{amf0.go,amf0_test.go}
  internal/rtmp/
    handshake.go, handshake_test.go
    chunk.go, chunk_test.go
    control.go, control_test.go         # protocol control messages + ack window
    command.go, command_test.go         # connect/publish/createStream
    conn.go
    server.go
    testdata/{obs_c1.bin,ffmpeg_c1.bin,obs_connect.bin,obs_publish.bin}
  internal/session/{session.go,session_test.go}
  internal/auth/{auth.go,auth_test.go}
  internal/pipeline/{pipeline.go,pipeline_test.go,sink.go}
  internal/metrics/metrics.go

infra/
  k3d/cluster.yaml                      # MODIFIED — TCP 1935 on the loadbalancer
  k8s/services/ingest/{deployment,service,kustomization}.yaml   # NEW
  k8s/jobs/control-migrate.yaml         # NEW — migration Job
  compose/docker-compose.infra.yml      # unchanged in 1a (MinIO arrives in 1b)

.github/workflows/ci.yml                # MODIFIED — integration tests, ingest build
Makefile                                # MODIFIED — test-int, run-ingest, stream-test
```

---

# Part A — `control`

Built first because `ingest`'s auth hop has nothing to call until it exists.

---

### Task 1: Drizzle wiring, the `identity` schema, and the integration-test harness

**Files:**

- Modify: `services/control/package.json`
- Create: `services/control/drizzle.config.ts`
- Create: `services/control/src/shared/env.ts`
- Create: `services/control/src/shared/database.ts`
- Create: `services/control/src/shared/database.module.ts`
- Create: `services/control/src/modules/identity/schema.ts`
- Modify: `services/control/src/modules/identity/index.ts`
- Modify: `services/control/src/app.module.ts`
- Create: `services/control/src/cli/migrate.ts`
- Create: `services/control/test/support/postgres.ts`
- Create: `services/control/jest.integration.config.js`
- Test: `services/control/test/identity.int-spec.ts`

**Interfaces:**

- Consumes: nothing.
- Produces:
  - `requireEnv(name: string): string`
  - `type Database = NodePgDatabase<Record<string, never>>`
  - `createPool(url: string): Pool`
  - `createDatabase(pool: Pool): Database`
  - `DATABASE` and `PG_POOL` DI tokens (string constants), exported from `shared/database.module.ts`
  - `identitySchema`, `users` (Drizzle table) from `modules/identity/schema.ts`
  - `startPostgres(): Promise<{ url: string; stop: () => Promise<void> }>` from `test/support/postgres.ts`
  - `runMigrations(db: Database): Promise<void>` from `src/cli/migrate.ts`

- [ ] **Step 1: Add dependencies**

```bash
cd services/control
pnpm add drizzle-orm@^0.36.0 pg@^8.13.0
pnpm add -D drizzle-kit@^0.28.0 @types/pg@^8.11.0 @testcontainers/postgresql@^10.13.0
```

Then add these scripts to `services/control/package.json`, alongside the existing ones:

```json
"db:generate": "drizzle-kit generate",
"db:migrate": "ts-node src/cli/migrate.ts",
"test:int": "jest --config jest.integration.config.js --runInBand"
```

- [ ] **Step 2: Write the environment helper**

Create `services/control/src/shared/env.ts`:

```ts
/**
 * Reads a required environment variable, failing loudly at startup.
 *
 * A service that boots with a missing DATABASE_URL and only discovers it
 * on the first request has turned a configuration error into a runtime
 * one. Fail at construction instead.
 */
export function requireEnv(name: string): string {
  const value = process.env[name];
  if (value === undefined || value === '') {
    throw new Error(`config: ${name} is required`);
  }
  return value;
}
```

- [ ] **Step 3: Write the database factory**

Create `services/control/src/shared/database.ts`:

```ts
import { Pool } from 'pg';
import { drizzle, type NodePgDatabase } from 'drizzle-orm/node-postgres';

/**
 * The Drizzle handle. Typed with an empty schema map on purpose: each
 * module imports its own tables directly, so a global schema registry
 * would hand every module a typed reference to every other module's
 * tables and quietly undo the boundary.
 */
export type Database = NodePgDatabase<Record<string, never>>;

export function createPool(url: string): Pool {
  return new Pool({
    connectionString: url,
    max: Number(process.env.DATABASE_POOL_MAX ?? 10),
    // Bounded so a saturated pool surfaces as an error rather than an
    // unbounded queue of waiting callers.
    connectionTimeoutMillis: 5_000,
  });
}

export function createDatabase(pool: Pool): Database {
  return drizzle(pool);
}
```

- [ ] **Step 4: Write the Nest database module**

Create `services/control/src/shared/database.module.ts`:

```ts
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
```

- [ ] **Step 5: Write the `identity` schema**

Create `services/control/src/modules/identity/schema.ts`:

```ts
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
```

Replace `services/control/src/modules/identity/index.ts` with:

```ts
export { IdentityModule } from './identity.module';
export { identitySchema, users, type User, type NewUser } from './schema';
```

- [ ] **Step 6: Write the drizzle-kit config**

Create `services/control/drizzle.config.ts`:

```ts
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
```

- [ ] **Step 7: Write the migration runner**

Create `services/control/src/cli/migrate.ts`:

```ts
import { join } from 'node:path';
import { migrate } from 'drizzle-orm/node-postgres/migrator';
import { createDatabase, createPool, type Database } from '../shared/database';
import { requireEnv } from '../shared/env';

const MIGRATIONS_FOLDER = join(__dirname, '..', '..', 'drizzle');

export async function runMigrations(db: Database): Promise<void> {
  await migrate(db, { migrationsFolder: MIGRATIONS_FOLDER });
}

async function main(): Promise<void> {
  const pool = createPool(requireEnv('DATABASE_URL'));
  try {
    await runMigrations(createDatabase(pool));
    console.log('migrations applied');
  } finally {
    await pool.end();
  }
}

// Only run when invoked directly, so the test harness can import
// runMigrations without starting a process that calls process.exit.
if (require.main === module) {
  main().catch((err: unknown) => {
    console.error(err);
    process.exit(1);
  });
}
```

- [ ] **Step 8: Register `DatabaseModule`**

In `services/control/src/app.module.ts`, add the import and put `DatabaseModule` first in `imports`:

```ts
import { DatabaseModule } from './shared/database.module';
```

```ts
  imports: [
    DatabaseModule,
    IdentityModule,
    // …the existing nine
  ],
```

- [ ] **Step 9: Write the testcontainers harness**

Create `services/control/test/support/postgres.ts`:

```ts
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { createDatabase, createPool, type Database } from '../../src/shared/database';
import { runMigrations } from '../../src/cli/migrate';
import type { Pool } from 'pg';

export interface TestDatabase {
  db: Database;
  pool: Pool;
  url: string;
  stop: () => Promise<void>;
}

/**
 * Starts a real Postgres, applies the committed migrations, and hands
 * back a Drizzle handle. Real infrastructure rather than a mock: a mocked
 * database encodes beliefs about Postgres, and discovering those beliefs
 * are wrong is the point of an integration test.
 */
export async function startPostgres(): Promise<TestDatabase> {
  const container: StartedPostgreSqlContainer = await new PostgreSqlContainer(
    'postgres:16-alpine',
  ).start();

  const url = container.getConnectionUri();
  const pool = createPool(url);
  const db = createDatabase(pool);
  await runMigrations(db);

  return {
    db,
    pool,
    url,
    stop: async (): Promise<void> => {
      await pool.end();
      await container.stop();
    },
  };
}
```

- [ ] **Step 10: Write the integration jest config**

Create `services/control/jest.integration.config.js`:

```js
module.exports = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  rootDir: '.',
  testRegex: '.*\\.int-spec\\.ts$',
  moduleNameMapper: { '^@/(.*)$': '<rootDir>/src/$1' },
  // Pulling and starting a Postgres image is slow on a cold cache.
  testTimeout: 120_000,
};
```

The existing `jest.config.js` matches `.*\.(spec|e2e-spec)\.ts$`, so `.int-spec.ts` files are excluded from `pnpm test` and only run under `pnpm test:int`. That keeps `make test` runnable without Docker.

- [ ] **Step 11: Write the failing test**

Create `services/control/test/identity.int-spec.ts`:

```ts
import { sql } from 'drizzle-orm';
import { users } from '../src/modules/identity/schema';
import { startPostgres, type TestDatabase } from './support/postgres';

describe('identity schema', () => {
  let pg: TestDatabase;

  beforeAll(async () => {
    pg = await startPostgres();
  });

  afterAll(async () => {
    await pg.stop();
  });

  it('creates the identity schema, not public', async () => {
    const result = await pg.db.execute(
      sql`SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'identity'`,
    );
    expect(result.rows).toHaveLength(1);
  });

  it('round-trips a user', async () => {
    const [inserted] = await pg.db.insert(users).values({ handle: 'douglas' }).returning();

    expect(inserted.id).toMatch(/^[0-9a-f-]{36}$/);
    expect(inserted.handle).toBe('douglas');
    expect(inserted.createdAt).toBeInstanceOf(Date);
  });

  it('rejects a duplicate handle', async () => {
    await pg.db.insert(users).values({ handle: 'taken' });
    await expect(pg.db.insert(users).values({ handle: 'taken' })).rejects.toThrow();
  });
});
```

- [ ] **Step 12: Run the test to verify it fails**

Run: `pnpm --filter @dougtv/control test:int`
Expected: FAIL — no migration files exist yet, so `runMigrations` finds nothing and `identity.users` is missing.

- [ ] **Step 13: Generate and review the migration**

```bash
cd services/control
pnpm db:generate
```

Read the generated `drizzle/0000_*.sql`. It must contain `CREATE SCHEMA "identity";` and a `CREATE TABLE "identity"."users"`. Generated SQL is reviewed and committed like any other code — it is not a build artifact.

- [ ] **Step 14: Run the test to verify it passes**

Run: `pnpm --filter @dougtv/control test:int`
Expected: PASS — 3 tests.

- [ ] **Step 15: Verify the unit suite still runs without Docker**

Run: `pnpm --filter @dougtv/control test`
Expected: PASS, and no container is started.

- [ ] **Step 16: Commit**

```bash
git add services/control packages
git commit -m "feat(control): Drizzle wiring, identity schema and migration workflow"
```

---

### Task 2: The `channel` module and stream-key validation

**Files:**

- Create: `services/control/src/modules/channel/schema.ts`
- Create: `services/control/src/modules/channel/stream-key.ts`
- Create: `services/control/src/modules/channel/channel.service.ts`
- Modify: `services/control/src/modules/channel/channel.module.ts`
- Modify: `services/control/src/modules/channel/index.ts`
- Test: `services/control/test/channel.int-spec.ts`
- Test: `services/control/src/modules/channel/stream-key.spec.ts`

**Interfaces:**

- Consumes: `DATABASE` token and `Database` type (Task 1).
- Produces:
  - `generateStreamKey(): string` — returns `dtv_` + 43 base64url chars
  - `hashStreamKey(key: string): string` — SHA-256 hex, 64 chars
  - `channelSchema`, `channels` (Drizzle table)
  - `ChannelService.validateStreamKey(streamKey: string): Promise<ResolvedChannel | null>`
  - `interface ResolvedChannel { channelId: string; slug: string }`

- [ ] **Step 1: Write the failing unit test for stream keys**

Create `services/control/src/modules/channel/stream-key.spec.ts`:

```ts
import { generateStreamKey, hashStreamKey } from './stream-key';

describe('stream keys', () => {
  it('generates a prefixed, high-entropy key', () => {
    const key = generateStreamKey();
    expect(key).toMatch(/^dtv_[A-Za-z0-9_-]{43}$/);
  });

  it('generates a different key every time', () => {
    const keys = new Set(Array.from({ length: 100 }, () => generateStreamKey()));
    expect(keys.size).toBe(100);
  });

  it('hashes to stable 64-character hex', () => {
    const hash = hashStreamKey('dtv_example');
    expect(hash).toMatch(/^[0-9a-f]{64}$/);
    expect(hashStreamKey('dtv_example')).toBe(hash);
  });

  it('produces different hashes for different keys', () => {
    expect(hashStreamKey('a')).not.toBe(hashStreamKey('b'));
  });
});
```

- [ ] **Step 2: Run it to verify it fails**

Run: `pnpm --filter @dougtv/control test -- stream-key`
Expected: FAIL — `Cannot find module './stream-key'`.

- [ ] **Step 3: Implement stream keys**

Create `services/control/src/modules/channel/stream-key.ts`:

```ts
import { createHash, randomBytes } from 'node:crypto';

const KEY_BYTES = 32;
const PREFIX = 'dtv_';

/**
 * A stream key is a bearer token, not a password.
 *
 * 32 random bytes is 256 bits of entropy, so there is no dictionary to
 * attack and no rainbow table to precompute. That is why the hash below
 * is SHA-256 rather than argon2 or bcrypt: a slow KDF would buy no
 * security here and would consume most of the 200 ms validation budget
 * that `ingest` has on every publish. Password hashing arrives with
 * passwords.
 */
export function generateStreamKey(): string {
  return PREFIX + randomBytes(KEY_BYTES).toString('base64url');
}

export function hashStreamKey(key: string): string {
  return createHash('sha256').update(key, 'utf8').digest('hex');
}
```

- [ ] **Step 4: Run it to verify it passes**

Run: `pnpm --filter @dougtv/control test -- stream-key`
Expected: PASS — 4 tests.

- [ ] **Step 5: Write the `channel` schema**

Create `services/control/src/modules/channel/schema.ts`:

```ts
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
```

- [ ] **Step 6: Write the failing integration test**

Create `services/control/test/channel.int-spec.ts`:

```ts
import { users } from '../src/modules/identity/schema';
import { channels } from '../src/modules/channel/schema';
import { generateStreamKey, hashStreamKey } from '../src/modules/channel/stream-key';
import { ChannelService } from '../src/modules/channel/channel.service';
import { startPostgres, type TestDatabase } from './support/postgres';

describe('ChannelService.validateStreamKey', () => {
  let pg: TestDatabase;
  let service: ChannelService;
  let streamKey: string;
  let channelId: string;

  beforeAll(async () => {
    pg = await startPostgres();
    service = new ChannelService(pg.db);

    const [user] = await pg.db.insert(users).values({ handle: 'broadcaster' }).returning();
    streamKey = generateStreamKey();
    const [channel] = await pg.db
      .insert(channels)
      .values({
        userId: user.id,
        slug: 'broadcaster',
        streamKeyHash: hashStreamKey(streamKey),
      })
      .returning();
    channelId = channel.id;
  });

  afterAll(async () => {
    await pg.stop();
  });

  it('resolves a valid key to its channel', async () => {
    await expect(service.validateStreamKey(streamKey)).resolves.toEqual({
      channelId,
      slug: 'broadcaster',
    });
  });

  it('returns null for an unknown key', async () => {
    await expect(service.validateStreamKey(generateStreamKey())).resolves.toBeNull();
  });

  it('returns null for an empty key rather than querying', async () => {
    await expect(service.validateStreamKey('')).resolves.toBeNull();
  });

  it('does not store the key itself anywhere', async () => {
    const rows = await pg.db.select().from(channels);
    for (const row of rows) {
      expect(row.streamKeyHash).not.toBe(streamKey);
      expect(row.streamKeyHash).toMatch(/^[0-9a-f]{64}$/);
    }
  });
});
```

- [ ] **Step 7: Run it to verify it fails**

Run: `pnpm --filter @dougtv/control test:int -- channel`
Expected: FAIL — `Cannot find module '../src/modules/channel/channel.service'`.

- [ ] **Step 8: Implement `ChannelService`**

Create `services/control/src/modules/channel/channel.service.ts`:

```ts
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
```

- [ ] **Step 9: Wire the module and its public surface**

Replace `services/control/src/modules/channel/channel.module.ts`:

```ts
import { Module } from '@nestjs/common';
import { ChannelService } from './channel.service';

@Module({
  providers: [ChannelService],
  exports: [ChannelService],
})
export class ChannelModule {}
```

Replace `services/control/src/modules/channel/index.ts`:

```ts
export { ChannelModule } from './channel.module';
export { ChannelService, type ResolvedChannel } from './channel.service';
export { generateStreamKey, hashStreamKey } from './stream-key';
export { channelSchema, channels, type Channel, type NewChannel } from './schema';
```

- [ ] **Step 10: Generate and review the migration**

```bash
cd services/control && pnpm db:generate
```

Confirm the new SQL creates `CREATE SCHEMA "channel"` and `channel.channels` with **no** `REFERENCES identity.users`.

- [ ] **Step 11: Run both suites**

Run: `pnpm --filter @dougtv/control test:int -- channel`
Expected: PASS — 4 tests.

Run: `pnpm --filter @dougtv/control test`
Expected: PASS.

- [ ] **Step 12: Commit**

```bash
git add services/control
git commit -m "feat(control): channel module with hashed stream-key validation"
```

---

### Task 3: The `stream-session` module

**Files:**

- Create: `services/control/src/modules/stream-session/schema.ts`
- Create: `services/control/src/modules/stream-session/stream-session.service.ts`
- Modify: `services/control/src/modules/stream-session/stream-session.module.ts`
- Modify: `services/control/src/modules/stream-session/index.ts`
- Test: `services/control/test/stream-session.int-spec.ts`

**Interfaces:**

- Consumes: `DATABASE`, `Database` (Task 1).
- Produces:
  - `streamSessionSchema`, `sessions` (Drizzle table)
  - `type EndReason = 'publisher_disconnected' | 'idle_timeout' | 'read_timeout' | 'downstream_failure' | 'server_shutdown'`
  - `StreamSessionService.start(channelId: string, ingestNode: string): Promise<string>` — returns session id
  - `StreamSessionService.end(sessionId: string, reason: EndReason): Promise<void>`

- [ ] **Step 1: Write the schema**

Create `services/control/src/modules/stream-session/schema.ts`:

```ts
import { jsonb, pgSchema, text, timestamp, uuid } from 'drizzle-orm/pg-core';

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

export type Session = typeof sessions.$inferSelect;
```

- [ ] **Step 2: Write the failing test**

Create `services/control/test/stream-session.int-spec.ts`:

```ts
import { eq } from 'drizzle-orm';
import { sessions } from '../src/modules/stream-session/schema';
import { StreamSessionService } from '../src/modules/stream-session/stream-session.service';
import { startPostgres, type TestDatabase } from './support/postgres';

const CHANNEL_ID = '11111111-1111-4111-8111-111111111111';

describe('StreamSessionService', () => {
  let pg: TestDatabase;
  let service: StreamSessionService;

  beforeAll(async () => {
    pg = await startPostgres();
    service = new StreamSessionService(pg.db);
  });

  afterAll(async () => {
    await pg.stop();
  });

  it('opens a session that is live until ended', async () => {
    const id = await service.start(CHANNEL_ID, 'ingest-0');

    const [row] = await pg.db.select().from(sessions).where(eq(sessions.id, id));
    expect(row.channelId).toBe(CHANNEL_ID);
    expect(row.ingestNode).toBe('ingest-0');
    expect(row.startedAt).toBeInstanceOf(Date);
    expect(row.endedAt).toBeNull();
    expect(row.endReason).toBeNull();
    expect(row.renditions).toEqual([]);
  });

  it('closes a session with a reason', async () => {
    const id = await service.start(CHANNEL_ID, 'ingest-0');
    await service.end(id, 'publisher_disconnected');

    const [row] = await pg.db.select().from(sessions).where(eq(sessions.id, id));
    expect(row.endedAt).toBeInstanceOf(Date);
    expect(row.endReason).toBe('publisher_disconnected');
  });

  it('is idempotent on end — a second call does not move endedAt', async () => {
    const id = await service.start(CHANNEL_ID, 'ingest-0');
    await service.end(id, 'idle_timeout');
    const [first] = await pg.db.select().from(sessions).where(eq(sessions.id, id));

    await service.end(id, 'server_shutdown');
    const [second] = await pg.db.select().from(sessions).where(eq(sessions.id, id));

    expect(second.endedAt).toEqual(first.endedAt);
    expect(second.endReason).toBe('idle_timeout');
  });

  it('ignores an unknown session id rather than throwing', async () => {
    await expect(
      service.end('22222222-2222-4222-8222-222222222222', 'server_shutdown'),
    ).resolves.toBeUndefined();
  });
});
```

The idempotency test matters: `ingest` may end a session from both the read loop and the shutdown path, and a duplicate call must not rewrite history.

- [ ] **Step 3: Run it to verify it fails**

Run: `pnpm --filter @dougtv/control test:int -- stream-session`
Expected: FAIL — `Cannot find module '../src/modules/stream-session/stream-session.service'`.

- [ ] **Step 4: Implement the service**

Create `services/control/src/modules/stream-session/stream-session.service.ts`:

```ts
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
   * ended the stream.
   */
  async end(sessionId: string, reason: EndReason): Promise<void> {
    await this.db
      .update(sessions)
      .set({ endedAt: new Date(), endReason: reason })
      .where(and(eq(sessions.id, sessionId), isNull(sessions.endedAt)));
  }
}
```

- [ ] **Step 5: Wire the module**

Replace `services/control/src/modules/stream-session/stream-session.module.ts`:

```ts
import { Module } from '@nestjs/common';
import { StreamSessionService } from './stream-session.service';

@Module({
  providers: [StreamSessionService],
  exports: [StreamSessionService],
})
export class StreamSessionModule {}
```

Replace `services/control/src/modules/stream-session/index.ts`:

```ts
export { StreamSessionModule } from './stream-session.module';
export { StreamSessionService } from './stream-session.service';
export { streamSessionSchema, sessions, type EndReason, type Session } from './schema';
```

- [ ] **Step 6: Generate the migration and run the test**

```bash
cd services/control && pnpm db:generate
```

Run: `pnpm --filter @dougtv/control test:int -- stream-session`
Expected: PASS — 4 tests.

- [ ] **Step 7: Commit**

```bash
git add services/control
git commit -m "feat(control): stream-session module with idempotent session close"
```

---

### Task 4: Enforce the cross-schema foreign-key ban

**Files:**

- Test: `services/control/test/schema-boundaries.int-spec.ts`

**Interfaces:**

- Consumes: `startPostgres` (Task 1), all three schemas (Tasks 1–3).
- Produces: nothing importable. This task's deliverable is a guard.

- [ ] **Step 1: Write the test**

Create `services/control/test/schema-boundaries.int-spec.ts`:

```ts
import { sql } from 'drizzle-orm';
import { startPostgres, type TestDatabase } from './support/postgres';

const MODULE_SCHEMAS = ['identity', 'channel', 'stream_session'];

describe('module schema boundaries', () => {
  let pg: TestDatabase;

  beforeAll(async () => {
    pg = await startPostgres();
  });

  afterAll(async () => {
    await pg.stop();
  });

  /**
   * The rule this guards: schema per module, no cross-schema foreign
   * keys, no cross-module joins. A cross-schema FK is what turns a later
   * extraction of a module into a rewrite instead of a migration, and it
   * is a single convenient line to add during review fatigue. Make the
   * build the thing that refuses.
   */
  it('has no foreign key crossing a module schema', async () => {
    const result = await pg.db.execute(sql`
      SELECT
        tc.table_schema     AS from_schema,
        tc.table_name       AS from_table,
        tc.constraint_name  AS constraint_name,
        ccu.table_schema    AS to_schema,
        ccu.table_name      AS to_table
      FROM information_schema.table_constraints tc
      JOIN information_schema.constraint_column_usage ccu
        ON tc.constraint_name = ccu.constraint_name
       AND tc.table_schema    = ccu.constraint_schema
      WHERE tc.constraint_type = 'FOREIGN KEY'
        AND tc.table_schema  <> ccu.table_schema
    `);

    expect(result.rows).toEqual([]);
  });

  it('created every module schema', async () => {
    const result = await pg.db.execute(sql`
      SELECT schema_name FROM information_schema.schemata
      WHERE schema_name = ANY(${sql.raw(`ARRAY['${MODULE_SCHEMAS.join("','")}']`)})
    `);

    expect(result.rows).toHaveLength(MODULE_SCHEMAS.length);
  });

  it('put no module table in public', async () => {
    const result = await pg.db.execute(sql`
      SELECT table_name FROM information_schema.tables
      WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
        AND table_name <> '__drizzle_migrations'
    `);

    expect(result.rows).toEqual([]);
  });
});
```

- [ ] **Step 2: Run it**

Run: `pnpm --filter @dougtv/control test:int -- schema-boundaries`
Expected: PASS — 3 tests.

- [ ] **Step 3: Prove the guard actually bites**

Temporarily add `.references(() => users.id)` to `userId` in `services/control/src/modules/channel/schema.ts`, regenerate, and re-run:

```bash
cd services/control && pnpm db:generate && pnpm test:int -- schema-boundaries
```

Expected: FAIL on the first test, reporting the offending constraint. **Then revert both the schema edit and the generated migration** — a guard nobody has watched fail is a guard nobody knows works.

```bash
git checkout services/control/src/modules/channel/schema.ts services/control/drizzle
```

- [ ] **Step 4: Commit**

```bash
git add services/control/test/schema-boundaries.int-spec.ts
git commit -m "test(control): fail the build on any cross-schema foreign key"
```

---

### Task 5: The `dougtv.stream.v1` contract

**Files:**

- Create: `packages/proto/dougtv/stream/v1/stream.proto`
- Modify: `packages/proto/package.json`

**Interfaces:**

- Consumes: nothing.
- Produces, for both Go and TypeScript consumers:
  - `StreamService.ValidateStreamKey(ValidateStreamKeyRequest) → ValidateStreamKeyResponse`
  - `StreamService.StartSession(StartSessionRequest) → StartSessionResponse`
  - `StreamService.EndSession(EndSessionRequest) → EndSessionResponse`
  - `enum EndReason`
  - Go import path `github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/stream/v1`, package alias `streamv1`

- [ ] **Step 1: Write the proto**

Create `packages/proto/dougtv/stream/v1/stream.proto`:

```proto
syntax = "proto3";
package dougtv.stream.v1;

option go_package = "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/stream/v1;streamv1";

// StreamService is control's synchronous surface for the ingest tier.
//
// Every call here sits on the live publishing path, so each one has a
// declared budget on the caller's side. ValidateStreamKey is the only
// one that fails closed: a stream that cannot be authorised must not be
// accepted. The session calls fail open — losing a session row is a
// bookkeeping problem, and dropping a live broadcast to fix bookkeeping
// is the wrong trade.
service StreamService {
  // Budget: 200ms. On timeout or error, ingest rejects the publish.
  rpc ValidateStreamKey(ValidateStreamKeyRequest) returns (ValidateStreamKeyResponse);

  // Budget: 500ms. On failure ingest keeps the stream and logs.
  rpc StartSession(StartSessionRequest) returns (StartSessionResponse);

  // Budget: 500ms. Best-effort; the session is closed by a sweeper if
  // this never lands.
  rpc EndSession(EndSessionRequest) returns (EndSessionResponse);
}

message ValidateStreamKeyRequest {
  // The raw key as presented by the publisher. Never logged.
  string stream_key = 1;
}

message ValidateStreamKeyResponse {
  bool valid = 1;
  // Set only when valid is true.
  string channel_id = 2;
  string channel_slug = 3;
}

message StartSessionRequest {
  string channel_id = 1;
  // Which ingest pod holds the publisher, e.g. the hostname.
  string ingest_node = 2;
}

message StartSessionResponse {
  string session_id = 1;
}

// Why a session stopped. Mirrored as a string union in control's
// stream_session schema; the gRPC controller is the only place the two
// are mapped.
enum EndReason {
  END_REASON_UNSPECIFIED = 0;
  END_REASON_PUBLISHER_DISCONNECTED = 1;
  END_REASON_IDLE_TIMEOUT = 2;
  END_REASON_READ_TIMEOUT = 3;
  END_REASON_DOWNSTREAM_FAILURE = 4;
  END_REASON_SERVER_SHUTDOWN = 5;
}

message EndSessionRequest {
  string session_id = 1;
  EndReason reason = 2;
}

message EndSessionResponse {}
```

- [ ] **Step 2: Ship the `.proto` files in the package**

NestJS's gRPC transport loads `.proto` at runtime through `@grpc/proto-loader`, so the source files must exist inside the image. `control`'s image is built with `pnpm deploy`, which copies only what `files` declares — today that is `gen/ts` alone, so the proto would be missing and the microservice would fail to start.

In `packages/proto/package.json`, change:

```json
  "files": [
    "gen/ts",
    "dougtv"
  ],
```

- [ ] **Step 3: Lint and generate**

```bash
pnpm --filter @dougtv/proto lint
pnpm --filter @dougtv/proto build
```

Expected: lint passes under `STANDARD` (the enum values carry the `END_REASON_` prefix and the zero value is `_UNSPECIFIED`, both of which `STANDARD` requires), and generation writes `packages/proto/gen/go/dougtv/stream/v1/{stream.pb.go,stream_grpc.pb.go}` plus `packages/proto/gen/ts/dougtv/stream/v1/stream_pb.ts`.

- [ ] **Step 4: Verify the Go package compiles**

Run: `go build ./packages/proto/gen/go/dougtv/stream/v1/`
Expected: no output.

- [ ] **Step 5: Check nothing broke against main**

Run: `pnpm --filter @dougtv/proto breaking`
Expected: PASS — this only adds a file.

- [ ] **Step 6: Commit**

```bash
git add packages/proto
git commit -m "feat(proto): dougtv.stream.v1 contract for the ingest to control hop"
```

---

### Task 6: `control` serves gRPC, and readiness learns about Postgres

**Files:**

- Modify: `services/control/package.json`
- Create: `services/control/src/modules/stream-session/stream.grpc.controller.ts`
- Modify: `services/control/src/modules/stream-session/stream-session.module.ts`
- Modify: `services/control/src/main.ts`
- Modify: `services/control/src/shared/health.controller.ts`
- Test: `services/control/src/shared/health.controller.spec.ts`
- Test: `services/control/test/stream-grpc.int-spec.ts`

**Interfaces:**

- Consumes: `ChannelService` (Task 2), `StreamSessionService` (Task 3), `PG_POOL` (Task 1), the proto (Task 5).
- Produces:
  - a gRPC server on `GRPC_PORT` (default `50051`) speaking `dougtv.stream.v1.StreamService`
  - `GET /readyz` returning 503 when Postgres is unreachable

- [ ] **Step 1: Add dependencies**

```bash
cd services/control
pnpm add @nestjs/microservices@^11.0.1 @grpc/grpc-js@^1.12.0 @grpc/proto-loader@^0.7.13 @dougtv/proto@workspace:*
```

(`@dougtv/proto` is already a dependency; re-running is harmless and makes the requirement explicit.)

- [ ] **Step 2: Write the failing health test**

Create `services/control/src/shared/health.controller.spec.ts`:

```ts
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
  it('reports liveness without touching the database', async () => {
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
```

- [ ] **Step 3: Run it to verify it fails**

Run: `pnpm --filter @dougtv/control test -- health.controller`
Expected: FAIL — the current `HealthController` takes no constructor argument and has a synchronous `readiness`.

- [ ] **Step 4: Implement the health controller**

Replace `services/control/src/shared/health.controller.ts`:

```ts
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
```

- [ ] **Step 5: Run it to verify it passes**

Run: `pnpm --filter @dougtv/control test -- health.controller`
Expected: PASS — 3 tests.

- [ ] **Step 6: Write the gRPC controller**

Create `services/control/src/modules/stream-session/stream.grpc.controller.ts`:

```ts
import { Controller } from '@nestjs/common';
import { GrpcMethod } from '@nestjs/microservices';
// Crossing a module boundary through the public index.ts, which is what
// eslint-plugin-boundaries permits. A deep import here would fail lint.
import { ChannelService } from '../channel';
import { StreamSessionService } from './stream-session.service';
import type { EndReason } from './schema';

const SERVICE_NAME = 'StreamService';

/**
 * proto-loader delivers enum values as their symbolic names. This map is
 * the single place dougtv.stream.v1.EndReason meets the database's
 * string union; an unrecognised value degrades rather than throws,
 * because refusing to close a session over an unknown reason code would
 * leave a row live forever.
 */
const END_REASONS: Record<string, EndReason> = {
  END_REASON_PUBLISHER_DISCONNECTED: 'publisher_disconnected',
  END_REASON_IDLE_TIMEOUT: 'idle_timeout',
  END_REASON_READ_TIMEOUT: 'read_timeout',
  END_REASON_DOWNSTREAM_FAILURE: 'downstream_failure',
  END_REASON_SERVER_SHUTDOWN: 'server_shutdown',
};

interface ValidateStreamKeyRequest {
  streamKey: string;
}
interface StartSessionRequest {
  channelId: string;
  ingestNode: string;
}
interface EndSessionRequest {
  sessionId: string;
  reason?: string;
}

@Controller()
export class StreamGrpcController {
  constructor(
    private readonly channels: ChannelService,
    private readonly sessions: StreamSessionService,
  ) {}

  @GrpcMethod(SERVICE_NAME, 'ValidateStreamKey')
  async validateStreamKey(
    request: ValidateStreamKeyRequest,
  ): Promise<{ valid: boolean; channelId: string; channelSlug: string }> {
    const resolved = await this.channels.validateStreamKey(request.streamKey ?? '');
    if (!resolved) {
      // Deliberately no detail about why. A publisher learning whether a
      // key exists but is wrong, versus does not exist, is an oracle.
      return { valid: false, channelId: '', channelSlug: '' };
    }
    return { valid: true, channelId: resolved.channelId, channelSlug: resolved.slug };
  }

  @GrpcMethod(SERVICE_NAME, 'StartSession')
  async startSession(request: StartSessionRequest): Promise<{ sessionId: string }> {
    const sessionId = await this.sessions.start(request.channelId, request.ingestNode);
    return { sessionId };
  }

  @GrpcMethod(SERVICE_NAME, 'EndSession')
  async endSession(request: EndSessionRequest): Promise<Record<string, never>> {
    const reason = END_REASONS[request.reason ?? ''] ?? 'publisher_disconnected';
    await this.sessions.end(request.sessionId, reason);
    return {};
  }
}
```

- [ ] **Step 7: Wire the module**

Replace `services/control/src/modules/stream-session/stream-session.module.ts`:

```ts
import { Module } from '@nestjs/common';
import { ChannelModule } from '../channel';
import { StreamSessionService } from './stream-session.service';
import { StreamGrpcController } from './stream.grpc.controller';

@Module({
  imports: [ChannelModule],
  controllers: [StreamGrpcController],
  providers: [StreamSessionService],
  exports: [StreamSessionService],
})
export class StreamSessionModule {}
```

- [ ] **Step 8: Make `control` a hybrid application**

Replace `services/control/src/main.ts`:

```ts
import { dirname, join } from 'node:path';
import { NestFactory } from '@nestjs/core';
import { Transport, type MicroserviceOptions } from '@nestjs/microservices';
import { AppModule } from './app.module';

// Resolve the proto through the package rather than a relative path, so
// it works both from src/ in development and from the flattened tree
// that `pnpm deploy` produces in the image.
const protoRoot = dirname(require.resolve('@dougtv/proto/package.json'));

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule);

  app.enableShutdownHooks();

  app.connectMicroservice<MicroserviceOptions>(
    {
      transport: Transport.GRPC,
      options: {
        package: 'dougtv.stream.v1',
        protoPath: join(protoRoot, 'dougtv/stream/v1/stream.proto'),
        loader: { includeDirs: [protoRoot] },
        url: `0.0.0.0:${Number(process.env.GRPC_PORT ?? 50051)}`,
      },
    },
    { inheritAppConfig: true },
  );

  await app.startAllMicroservices();

  const port = Number(process.env.PORT ?? 3000);
  await app.listen(port, '0.0.0.0');
}

void bootstrap();
```

- [ ] **Step 9: Write the failing gRPC integration test**

Create `services/control/test/stream-grpc.int-spec.ts`:

```ts
import { dirname, join } from 'node:path';
import { credentials, loadPackageDefinition, type Client } from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { Test } from '@nestjs/testing';
import { Transport, type MicroserviceOptions } from '@nestjs/microservices';
import type { INestMicroservice } from '@nestjs/common';
import { DATABASE, DatabaseModule, PG_POOL } from '../src/shared/database.module';
import { StreamSessionModule } from '../src/modules/stream-session';
import { users } from '../src/modules/identity/schema';
import { channels } from '../src/modules/channel/schema';
import { generateStreamKey, hashStreamKey } from '../src/modules/channel/stream-key';
import { startPostgres, type TestDatabase } from './support/postgres';

const GRPC_URL = '127.0.0.1:50251';
const protoRoot = dirname(require.resolve('@dougtv/proto/package.json'));

/* eslint-disable @typescript-eslint/no-explicit-any */
function makeClient(): any {
  const definition = loadSync(join(protoRoot, 'dougtv/stream/v1/stream.proto'), {
    includeDirs: [protoRoot],
  });
  const pkg = loadPackageDefinition(definition) as any;
  return new pkg.dougtv.stream.v1.StreamService(GRPC_URL, credentials.createInsecure());
}

function call<T>(client: any, method: string, request: unknown): Promise<T> {
  return new Promise((resolve, reject) => {
    client[method](request, (err: unknown, res: T) => (err ? reject(err) : resolve(res)));
  });
}
/* eslint-enable @typescript-eslint/no-explicit-any */

describe('StreamService over gRPC', () => {
  let pg: TestDatabase;
  let app: INestMicroservice;
  let client: ReturnType<typeof makeClient>;
  let streamKey: string;
  let channelId: string;

  beforeAll(async () => {
    pg = await startPostgres();

    // DatabaseModule must be in the graph: overrideProvider replaces a
    // provider, it does not create one. Its factory never runs, because
    // the override is substituted before instantiation — which is what
    // keeps requireEnv('DATABASE_URL') from throwing here.
    const moduleRef = await Test.createTestingModule({
      imports: [DatabaseModule, StreamSessionModule],
    })
      .overrideProvider(DATABASE)
      .useValue(pg.db)
      .overrideProvider(PG_POOL)
      .useValue(pg.pool)
      .compile();

    app = moduleRef.createNestMicroservice<MicroserviceOptions>({
      transport: Transport.GRPC,
      options: {
        package: 'dougtv.stream.v1',
        protoPath: join(protoRoot, 'dougtv/stream/v1/stream.proto'),
        loader: { includeDirs: [protoRoot] },
        url: GRPC_URL,
      },
    });
    await app.listen();

    const [user] = await pg.db.insert(users).values({ handle: 'grpc-user' }).returning();
    streamKey = generateStreamKey();
    const [channel] = await pg.db
      .insert(channels)
      .values({ userId: user.id, slug: 'grpc-channel', streamKeyHash: hashStreamKey(streamKey) })
      .returning();
    channelId = channel.id;

    client = makeClient();
  });

  afterAll(async () => {
    await app.close();
    await pg.stop();
  });

  it('validates a good key', async () => {
    const res = await call<{ valid: boolean; channelId: string; channelSlug: string }>(
      client,
      'ValidateStreamKey',
      { streamKey },
    );
    expect(res).toEqual({ valid: true, channelId, channelSlug: 'grpc-channel' });
  });

  it('rejects a bad key without leaking why', async () => {
    const res = await call<{ valid: boolean; channelId: string; channelSlug: string }>(
      client,
      'ValidateStreamKey',
      { streamKey: generateStreamKey() },
    );
    expect(res).toEqual({ valid: false, channelId: '', channelSlug: '' });
  });

  it('answers well inside the 200ms budget', async () => {
    const started = process.hrtime.bigint();
    await call(client, 'ValidateStreamKey', { streamKey });
    const elapsedMs = Number(process.hrtime.bigint() - started) / 1e6;

    // Generous on purpose: this asserts the shape of the work (one
    // indexed lookup, no KDF), not the speed of the CI runner.
    expect(elapsedMs).toBeLessThan(200);
  });

  it('starts and ends a session', async () => {
    const { sessionId } = await call<{ sessionId: string }>(client, 'StartSession', {
      channelId,
      ingestNode: 'ingest-test',
    });
    expect(sessionId).toMatch(/^[0-9a-f-]{36}$/);

    await expect(
      call(client, 'EndSession', { sessionId, reason: 'END_REASON_IDLE_TIMEOUT' }),
    ).resolves.toEqual({});
  });
});
```

- [ ] **Step 10: Run it to verify it fails, then passes**

Run: `pnpm --filter @dougtv/control test:int -- stream-grpc`
Expected first: FAIL — `StreamGrpcController` is not registered.
After Steps 6–8 are in place, re-run.
Expected: PASS — 4 tests.

- [ ] **Step 11: Verify the boundary lint still holds**

Run: `pnpm --filter @dougtv/control lint`
Expected: PASS. If it reports a boundaries violation on `../channel`, the import is reaching past `index.ts` — fix the import, not the lint rule.

- [ ] **Step 12: Commit**

```bash
git add services/control
git commit -m "feat(control): serve StreamService over gRPC and check Postgres in readiness"
```

---

### Task 7: `control` initialises OpenTelemetry

**Files:**

- Modify: `services/control/package.json`
- Create: `services/control/src/telemetry.ts`
- Create: `services/control/src/shared/telemetry.module.ts`
- Modify: `services/control/src/main.ts`
- Modify: `services/control/src/app.module.ts`
- Test: `services/control/src/telemetry.spec.ts`

**Interfaces:**

- Consumes: nothing.
- Produces:
  - `startTelemetry(): void` — idempotent, no-ops when already started
  - `shutdownTelemetry(): Promise<void>`
  - `normaliseOtlpEndpoint(raw: string): string | undefined`

**Scope note:** the spec's §4.4 pairs this with `POST /api/v1/playback-metrics`. That endpoint exists for the browser player, which Phase 1b builds, so only the SDK initialisation lands here. The endpoint is a Phase 1b task.

**Why this task exists:** Phase 0 built the instrumentation template in Go and left the Node tier uninstrumented — `control` has zero OpenTelemetry dependencies today. The repository convention is that _every_ service initialises telemetry, and the `ingest → control` hop is about to become the first cross-language call in the system. Without this, every trace dies at the service boundary.

- [ ] **Step 1: Add dependencies**

```bash
cd services/control
pnpm add @opentelemetry/sdk-node@^0.57.0 \
         @opentelemetry/auto-instrumentations-node@^0.55.0 \
         @opentelemetry/exporter-trace-otlp-grpc@^0.57.0 \
         @opentelemetry/exporter-metrics-otlp-grpc@^0.57.0 \
         @opentelemetry/sdk-metrics@^1.30.0 \
         @opentelemetry/resources@^1.30.0 \
         @opentelemetry/semantic-conventions@^1.28.0
```

- [ ] **Step 2: Write the failing test**

Create `services/control/src/telemetry.spec.ts`:

```ts
import { normaliseOtlpEndpoint } from './telemetry';

describe('normaliseOtlpEndpoint', () => {
  /**
   * The Go telemetry package takes a bare host:port (otlptracegrpc's
   * WithEndpoint), and every existing manifest is written that way. The
   * Node OTLP gRPC exporter wants a URL. Left alone, the same env var
   * that works for ws-gateway silently sends control's spans nowhere.
   */
  it('adds a scheme to a bare host:port', () => {
    expect(normaliseOtlpEndpoint('collector.observability.svc.cluster.local:4317')).toBe(
      'http://collector.observability.svc.cluster.local:4317',
    );
  });

  it('leaves an explicit scheme alone', () => {
    expect(normaliseOtlpEndpoint('https://collector:4317')).toBe('https://collector:4317');
    expect(normaliseOtlpEndpoint('http://collector:4317')).toBe('http://collector:4317');
  });

  it('treats empty as "no exporter", matching the Go package', () => {
    expect(normaliseOtlpEndpoint('')).toBeUndefined();
    expect(normaliseOtlpEndpoint('   ')).toBeUndefined();
  });
});
```

- [ ] **Step 3: Run it to verify it fails**

Run: `pnpm --filter @dougtv/control test -- telemetry`
Expected: FAIL — `Cannot find module './telemetry'`.

- [ ] **Step 4: Implement telemetry**

Create `services/control/src/telemetry.ts`:

```ts
import { NodeSDK } from '@opentelemetry/sdk-node';
import { getNodeAutoInstrumentations } from '@opentelemetry/auto-instrumentations-node';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-grpc';
import { OTLPMetricExporter } from '@opentelemetry/exporter-metrics-otlp-grpc';
import { PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';
import { resourceFromAttributes } from '@opentelemetry/resources';
import { ATTR_SERVICE_NAME, ATTR_SERVICE_VERSION } from '@opentelemetry/semantic-conventions';

const SERVICE_NAME = 'control';

/**
 * The Go telemetry package accepts a bare `host:port`; the Node OTLP gRPC
 * exporter requires a URL. Manifests are written for the Go form, so
 * normalise rather than maintaining two conventions.
 *
 * Empty means "no exporter" — providers still run and context still
 * propagates, output is discarded. Same contract as packages/go/telemetry,
 * which is what keeps tests and bare local runs working.
 */
export function normaliseOtlpEndpoint(raw: string): string | undefined {
  const trimmed = raw.trim();
  if (trimmed === '') return undefined;
  if (/^https?:\/\//.test(trimmed)) return trimmed;
  return `http://${trimmed}`;
}

let sdk: NodeSDK | undefined;

export function startTelemetry(): void {
  if (sdk !== undefined) return;

  const endpoint = normaliseOtlpEndpoint(process.env.OTEL_EXPORTER_OTLP_ENDPOINT ?? '');

  sdk = new NodeSDK({
    resource: resourceFromAttributes({
      [ATTR_SERVICE_NAME]: SERVICE_NAME,
      [ATTR_SERVICE_VERSION]: process.env.SERVICE_VERSION ?? 'dev',
      'deployment.environment.name': process.env.ENVIRONMENT ?? 'local',
    }),
    traceExporter: endpoint ? new OTLPTraceExporter({ url: endpoint }) : undefined,
    metricReader: endpoint
      ? new PeriodicExportingMetricReader({ exporter: new OTLPMetricExporter({ url: endpoint }) })
      : undefined,
    instrumentations: [
      getNodeAutoInstrumentations({
        // Probe traffic would dominate trace volume and tell us nothing.
        '@opentelemetry/instrumentation-http': {
          ignoreIncomingRequestHook: (req) => req.url === '/healthz' || req.url === '/readyz',
        },
        // Noisy and useless here.
        '@opentelemetry/instrumentation-fs': { enabled: false },
      }),
    ],
  });

  sdk.start();
}

export async function shutdownTelemetry(): Promise<void> {
  if (sdk === undefined) return;
  await sdk.shutdown();
  sdk = undefined;
}

// Start on import. Auto-instrumentation patches modules as they are
// required, so this file must be imported before anything it should
// instrument — see the first line of main.ts.
startTelemetry();
```

- [ ] **Step 5: Run it to verify it passes**

Run: `pnpm --filter @dougtv/control test -- telemetry`
Expected: PASS — 3 tests.

- [ ] **Step 6: Tear telemetry down with the app**

Create `services/control/src/shared/telemetry.module.ts`:

```ts
import { Module, type OnApplicationShutdown } from '@nestjs/common';
import { shutdownTelemetry } from '../telemetry';

/**
 * Telemetry is flushed last and its failure is swallowed, mirroring the
 * Go services' AddNonCritical: a process that shut down cleanly must not
 * report failure because its spans had nowhere to go.
 */
@Module({})
export class TelemetryModule implements OnApplicationShutdown {
  async onApplicationShutdown(): Promise<void> {
    try {
      await shutdownTelemetry();
    } catch (err) {
      console.warn('telemetry shutdown failed', err);
    }
  }
}
```

Register it in `services/control/src/app.module.ts` — **last** in `imports`, so its shutdown hook runs after the modules whose spans it is flushing:

```ts
import { TelemetryModule } from './shared/telemetry.module';
```

```ts
  imports: [
    DatabaseModule,
    IdentityModule,
    // …the rest…
    TelemetryModule,
  ],
```

- [ ] **Step 7: Import telemetry first in `main.ts`**

Add as the very first line of `services/control/src/main.ts`, above every other import:

```ts
// Must be first: auto-instrumentation patches modules at require time.
import './telemetry';
```

- [ ] **Step 8: Verify it starts without a collector**

```bash
DATABASE_URL=postgres://dougtv:dougtv@localhost:5432/dougtv \
OTEL_EXPORTER_OTLP_ENDPOINT= \
pnpm --filter @dougtv/control start
```

Expected: the app boots, `curl localhost:3000/healthz` returns `{"status":"ok"}`, and no exporter errors are logged. Stop it with Ctrl-C and confirm it exits 0.

- [ ] **Step 9: Commit**

```bash
git add services/control
git commit -m "feat(control): initialise OpenTelemetry and flush it on shutdown"
```

---

### Task 8: The seed CLI

**Files:**

- Create: `services/control/src/cli/seed.ts`
- Modify: `services/control/package.json`
- Test: `services/control/test/seed.int-spec.ts`

**Interfaces:**

- Consumes: `Database`, `users`, `channels`, `generateStreamKey`, `hashStreamKey`.
- Produces: `seedChannel(db: Database, handle: string, slug: string): Promise<{ userId: string; channelId: string; streamKey: string }>`

- [ ] **Step 1: Write the failing test**

Create `services/control/test/seed.int-spec.ts`:

```ts
import { eq } from 'drizzle-orm';
import { channels } from '../src/modules/channel/schema';
import { hashStreamKey } from '../src/modules/channel/stream-key';
import { seedChannel } from '../src/cli/seed';
import { startPostgres, type TestDatabase } from './support/postgres';

describe('seedChannel', () => {
  let pg: TestDatabase;

  beforeAll(async () => {
    pg = await startPostgres();
  });

  afterAll(async () => {
    await pg.stop();
  });

  it('creates a user and channel and returns a usable key', async () => {
    const result = await seedChannel(pg.db, 'douglas', 'douglas');

    expect(result.streamKey).toMatch(/^dtv_[A-Za-z0-9_-]{43}$/);

    const [channel] = await pg.db.select().from(channels).where(eq(channels.id, result.channelId));

    expect(channel.slug).toBe('douglas');
    expect(channel.userId).toBe(result.userId);
    expect(channel.streamKeyHash).toBe(hashStreamKey(result.streamKey));
  });

  it('is re-runnable — a second seed of the same slug rotates the key', async () => {
    const first = await seedChannel(pg.db, 'rotate', 'rotate');
    const second = await seedChannel(pg.db, 'rotate', 'rotate');

    expect(second.channelId).toBe(first.channelId);
    expect(second.streamKey).not.toBe(first.streamKey);

    const [channel] = await pg.db.select().from(channels).where(eq(channels.id, first.channelId));
    expect(channel.streamKeyHash).toBe(hashStreamKey(second.streamKey));
  });
});
```

- [ ] **Step 2: Run it to verify it fails**

Run: `pnpm --filter @dougtv/control test:int -- seed`
Expected: FAIL — `Cannot find module '../src/cli/seed'`.

- [ ] **Step 3: Implement the seed CLI**

Create `services/control/src/cli/seed.ts`:

```ts
import { eq } from 'drizzle-orm';
import { createDatabase, createPool, type Database } from '../shared/database';
import { requireEnv } from '../shared/env';
import { users } from '../modules/identity/schema';
import { channels } from '../modules/channel/schema';
import { generateStreamKey, hashStreamKey } from '../modules/channel/stream-key';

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
  const user = existingUsers.at(0) ?? (await db.insert(users).values({ handle }).returning()).at(0);
  if (!user) throw new Error('seed: failed to create user');

  const streamKey = generateStreamKey();
  const streamKeyHash = hashStreamKey(streamKey);

  const existingChannels = await db.select().from(channels).where(eq(channels.slug, slug)).limit(1);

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
```

- [ ] **Step 4: Add the script**

In `services/control/package.json`:

```json
"db:seed": "ts-node src/cli/seed.ts"
```

- [ ] **Step 5: Run the test**

Run: `pnpm --filter @dougtv/control test:int -- seed`
Expected: PASS — 2 tests.

- [ ] **Step 6: Try it against local Postgres**

```bash
docker compose -f infra/compose/docker-compose.infra.yml \
               -f infra/compose/docker-compose.dev.yml up -d postgres
DATABASE_URL=postgres://dougtv:dougtv@localhost:5432/dougtv pnpm --filter @dougtv/control db:migrate
DATABASE_URL=postgres://dougtv:dougtv@localhost:5432/dougtv pnpm --filter @dougtv/control db:seed
```

Expected: migrations apply, then a stream key is printed. **Save it** — Task 19 uses it, and it cannot be recovered.

- [ ] **Step 7: Commit**

```bash
git add services/control
git commit -m "feat(control): seed CLI that creates a channel and prints its stream key"
```

---

# Part B — `ingest`

RTMP is built bottom-up: encoding primitives, then framing, then commands, then the session that ties them together. Every layer is tested from bytes, so a failure names the layer that broke.

---

### Task 9: Extract `envcfg`, then scaffold `ingest` from the Phase 0 template

**Files:**

- Create: `packages/go/envcfg/envcfg.go`
- Create: `packages/go/envcfg/envcfg_test.go`
- Modify: `services/edge/ws-gateway/internal/config/config.go`
- Create: `services/edge/ingest/internal/config/config.go`
- Create: `services/edge/ingest/internal/config/config_test.go`
- Create: `services/edge/ingest/cmd/ingest/main.go`

**Interfaces:**

- Consumes: `packages/go/{telemetry,health,shutdown}`.
- Produces:
  - `envcfg.IntOr(key string, fallback int) (int, error)`
  - `envcfg.DurationOr(key string, fallback time.Duration) (time.Duration, error)`
  - `envcfg.StringOr(key, fallback string) string`
  - `config.Config` with fields `HTTPPort, RTMPPort int`, `ShutdownTimeout, DrainDelay, ReadTimeout, WriteTimeout, ControlTimeout, SessionTimeout, IdleTimeout, PublishReadTimeout time.Duration`, `ControlAddr, IngestNode string`, `PipelineBufferFrames int`
  - `config.Load() (Config, error)`

- [ ] **Step 1: Write the failing `envcfg` test**

Create `packages/go/envcfg/envcfg_test.go`:

```go
package envcfg_test

import (
	"testing"
	"time"

	"github.com/douglasedward/dougtv/packages/go/envcfg"
)

func TestIntOr(t *testing.T) {
	t.Run("returns the fallback when unset", func(t *testing.T) {
		got, err := envcfg.IntOr("DOUGTV_TEST_UNSET_INT", 42)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != 42 {
			t.Fatalf("got %d, want 42", got)
		}
	})

	t.Run("parses a set value", func(t *testing.T) {
		t.Setenv("DOUGTV_TEST_INT", "7")
		got, err := envcfg.IntOr("DOUGTV_TEST_INT", 42)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != 7 {
			t.Fatalf("got %d, want 7", got)
		}
	})

	t.Run("errors on a non-integer", func(t *testing.T) {
		t.Setenv("DOUGTV_TEST_INT", "seven")
		if _, err := envcfg.IntOr("DOUGTV_TEST_INT", 42); err == nil {
			t.Fatal("expected an error, got nil")
		}
	})
}

func TestDurationOr(t *testing.T) {
	t.Run("returns the fallback when unset", func(t *testing.T) {
		got, err := envcfg.DurationOr("DOUGTV_TEST_UNSET_DUR", 5*time.Second)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != 5*time.Second {
			t.Fatalf("got %s, want 5s", got)
		}
	})

	t.Run("errors on a bare number", func(t *testing.T) {
		t.Setenv("DOUGTV_TEST_DUR", "30")
		if _, err := envcfg.DurationOr("DOUGTV_TEST_DUR", time.Second); err == nil {
			t.Fatal("expected an error for a unitless duration, got nil")
		}
	})
}

func TestStringOr(t *testing.T) {
	t.Setenv("DOUGTV_TEST_STR", "")
	if got := envcfg.StringOr("DOUGTV_TEST_STR", "fallback"); got != "fallback" {
		t.Fatalf("got %q, want %q — empty must be treated as unset", got, "fallback")
	}
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `go test ./packages/go/envcfg/...`
Expected: FAIL — no non-test Go files in the directory.

- [ ] **Step 3: Implement `envcfg`**

Create `packages/go/envcfg/envcfg.go`:

```go
// Package envcfg parses typed values from the environment.
//
// Extracted from ws-gateway's config package when ingest became the
// second consumer and transcoder the prospective third. It performs no
// I/O beyond reading the environment, so callers stay testable.
package envcfg

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// StringOr returns the value of key, or fallback when it is unset or
// empty. Empty counts as unset: an env var set to "" in a manifest is a
// mistake, not a deliberate empty string.
func StringOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func IntOr(key string, fallback int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("config: %s must be an integer, got %q", key, v)
	}
	return parsed, nil
}

func DurationOr(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("config: %s must be a duration such as \"30s\", got %q", key, v)
	}
	return parsed, nil
}
```

- [ ] **Step 4: Run it to verify it passes**

Run: `go test ./packages/go/envcfg/...`
Expected: PASS.

- [ ] **Step 5: Point ws-gateway at the shared package**

In `services/edge/ws-gateway/internal/config/config.go`, delete the private `intOr` and `durationOr` functions and import `envcfg`, replacing each call site (`intOr(` → `envcfg.IntOr(`, `durationOr(` → `envcfg.DurationOr(`).

Run: `go test ./services/edge/ws-gateway/... -race -count=1`
Expected: PASS — ws-gateway's existing config tests must be untouched and still green. If any test referenced the private helpers directly, that is the signal the extraction changed behaviour; it should not have.

- [ ] **Step 6: Write the failing `ingest` config test**

Create `services/edge/ingest/internal/config/config_test.go`:

```go
package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/config"
)

func TestLoadDefaults(t *testing.T) {
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.HTTPPort != 8080 {
		t.Errorf("HTTPPort = %d, want 8080", cfg.HTTPPort)
	}
	if cfg.RTMPPort != 1935 {
		t.Errorf("RTMPPort = %d, want 1935", cfg.RTMPPort)
	}
	if cfg.ControlTimeout != 200*time.Millisecond {
		t.Errorf("ControlTimeout = %s, want 200ms — this is the spec's budget", cfg.ControlTimeout)
	}
	if cfg.PipelineBufferFrames <= 0 {
		t.Errorf("PipelineBufferFrames = %d, want a positive capacity", cfg.PipelineBufferFrames)
	}
}

func TestLoadRejectsBadValues(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{
			name:    "drain delay at or above shutdown timeout",
			env:     map[string]string{"DRAIN_DELAY": "30s", "SHUTDOWN_TIMEOUT": "30s"},
			wantErr: "DRAIN_DELAY",
		},
		{
			name:    "rtmp port out of range",
			env:     map[string]string{"RTMP_PORT": "70000"},
			wantErr: "RTMP_PORT",
		},
		{
			name:    "http and rtmp on the same port",
			env:     map[string]string{"PORT": "1935"},
			wantErr: "must differ",
		},
		{
			name:    "zero pipeline buffer",
			env:     map[string]string{"PIPELINE_BUFFER_FRAMES": "0"},
			wantErr: "PIPELINE_BUFFER_FRAMES",
		},
		{
			name:    "unbounded control timeout",
			env:     map[string]string{"CONTROL_TIMEOUT": "0s"},
			wantErr: "CONTROL_TIMEOUT",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			_, err := config.Load()
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error %q does not mention %q", err, tt.wantErr)
			}
		})
	}
}
```

- [ ] **Step 7: Run it to verify it fails**

Run: `go test ./services/edge/ingest/internal/config/...`
Expected: FAIL — package does not exist.

- [ ] **Step 8: Implement the config**

Create `services/edge/ingest/internal/config/config.go`:

```go
// Package config parses ingest configuration from the environment.
// It performs no I/O so it is fully testable.
package config

import (
	"fmt"
	"os"
	"time"

	"github.com/douglasedward/dougtv/packages/go/envcfg"
)

// Config holds ingest's runtime settings.
type Config struct {
	// HTTPPort serves health and metrics only. RTMP has its own listener.
	HTTPPort int
	RTMPPort int

	// ShutdownTimeout bounds the whole drain sequence. Keep it below the
	// pod's terminationGracePeriodSeconds.
	ShutdownTimeout time.Duration

	// DrainDelay is time spent still serving after readiness starts
	// failing, so Kubernetes drops this pod from Service endpoints before
	// the listeners close. Spent inside ShutdownTimeout, not on top of it.
	DrainDelay time.Duration

	ReadTimeout  time.Duration
	WriteTimeout time.Duration

	// ControlAddr is control's gRPC endpoint, host:port.
	ControlAddr string

	// ControlTimeout budgets stream-key validation. Spec §3.5: 200ms,
	// fail closed.
	ControlTimeout time.Duration

	// SessionTimeout budgets StartSession/EndSession. Longer than
	// ControlTimeout because these fail open — losing a session row is a
	// bookkeeping problem, and killing a live broadcast over bookkeeping
	// is the wrong trade.
	SessionTimeout time.Duration

	// IdleTimeout closes a connection that authenticated but never
	// published. PublishReadTimeout closes a publisher that stopped
	// sending. Without both, a half-open TCP connection holds a session
	// open indefinitely.
	IdleTimeout        time.Duration
	PublishReadTimeout time.Duration

	// PipelineBufferFrames is the capacity of the bounded channel between
	// the RTMP read loop and the downstream sink. Required by the
	// no-unbounded-queues rule; the drop policy lives in internal/pipeline.
	PipelineBufferFrames int

	// IngestNode identifies this pod in session rows.
	IngestNode string
}

func Load() (Config, error) {
	httpPort, err := envcfg.IntOr("PORT", 8080)
	if err != nil {
		return Config{}, err
	}
	if httpPort < 1 || httpPort > 65535 {
		return Config{}, fmt.Errorf("config: PORT must be in [1,65535], got %d", httpPort)
	}

	rtmpPort, err := envcfg.IntOr("RTMP_PORT", 1935)
	if err != nil {
		return Config{}, err
	}
	if rtmpPort < 1 || rtmpPort > 65535 {
		return Config{}, fmt.Errorf("config: RTMP_PORT must be in [1,65535], got %d", rtmpPort)
	}
	if rtmpPort == httpPort {
		return Config{}, fmt.Errorf("config: PORT and RTMP_PORT must differ, both are %d", httpPort)
	}

	shutdownTimeout, err := envcfg.DurationOr("SHUTDOWN_TIMEOUT", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	drainDelay, err := envcfg.DurationOr("DRAIN_DELAY", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	if drainDelay < 0 {
		return Config{}, fmt.Errorf("config: DRAIN_DELAY must not be negative, got %s", drainDelay)
	}
	if drainDelay >= shutdownTimeout {
		return Config{}, fmt.Errorf(
			"config: DRAIN_DELAY (%s) must be below SHUTDOWN_TIMEOUT (%s), or the listeners never close before the deadline",
			drainDelay, shutdownTimeout)
	}

	readTimeout, err := envcfg.DurationOr("READ_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	writeTimeout, err := envcfg.DurationOr("WRITE_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	controlTimeout, err := envcfg.DurationOr("CONTROL_TIMEOUT", 200*time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	if controlTimeout <= 0 {
		return Config{}, fmt.Errorf(
			"config: CONTROL_TIMEOUT must be positive, got %s — an unbounded synchronous dependency is not permitted",
			controlTimeout)
	}

	sessionTimeout, err := envcfg.DurationOr("CONTROL_SESSION_TIMEOUT", 500*time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	if sessionTimeout <= 0 {
		return Config{}, fmt.Errorf("config: CONTROL_SESSION_TIMEOUT must be positive, got %s", sessionTimeout)
	}

	idleTimeout, err := envcfg.DurationOr("RTMP_IDLE_TIMEOUT", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	publishReadTimeout, err := envcfg.DurationOr("RTMP_READ_TIMEOUT", 15*time.Second)
	if err != nil {
		return Config{}, err
	}

	bufferFrames, err := envcfg.IntOr("PIPELINE_BUFFER_FRAMES", 256)
	if err != nil {
		return Config{}, err
	}
	if bufferFrames <= 0 {
		return Config{}, fmt.Errorf(
			"config: PIPELINE_BUFFER_FRAMES must be positive, got %d — every buffer declares a capacity",
			bufferFrames)
	}

	node := envcfg.StringOr("INGEST_NODE", "")
	if node == "" {
		host, err := os.Hostname()
		if err != nil {
			return Config{}, fmt.Errorf("config: INGEST_NODE unset and hostname unavailable: %w", err)
		}
		node = host
	}

	return Config{
		HTTPPort:             httpPort,
		RTMPPort:             rtmpPort,
		ShutdownTimeout:      shutdownTimeout,
		DrainDelay:           drainDelay,
		ReadTimeout:          readTimeout,
		WriteTimeout:         writeTimeout,
		ControlAddr:          envcfg.StringOr("CONTROL_GRPC_ADDR", "localhost:50051"),
		ControlTimeout:       controlTimeout,
		SessionTimeout:       sessionTimeout,
		IdleTimeout:          idleTimeout,
		PublishReadTimeout:   publishReadTimeout,
		PipelineBufferFrames: bufferFrames,
		IngestNode:           node,
	}, nil
}
```

- [ ] **Step 9: Run it to verify it passes**

Run: `go test ./services/edge/ingest/... -race -count=1`
Expected: PASS.

- [ ] **Step 10: Write the HTTP-only `main.go`**

Create `services/edge/ingest/cmd/ingest/main.go`. This is the Phase 0 template verbatim in shape; the RTMP listener joins it in Task 17.

```go
// Command ingest accepts RTMP publishers, authenticates them against
// control, and forwards decoded frames downstream.
//
// The ordering in run() is load-bearing and matches ws-gateway: telemetry
// is initialised first so later failures are traced, and torn down last so
// final spans still export.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/douglasedward/dougtv/packages/go/health"
	"github.com/douglasedward/dougtv/packages/go/shutdown"
	"github.com/douglasedward/dougtv/packages/go/telemetry"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/config"
)

const serviceName = "ingest"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	if err := run(); err != nil {
		logger.Error("fatal", "error", err)
		os.Exit(1)
	}
	logger.Info("stopped cleanly")
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := shutdown.WaitForSignal(context.Background())
	defer stop()

	teardown := shutdown.New(cfg.ShutdownTimeout - cfg.DrainDelay)

	telemetryShutdown, err := telemetry.Init(ctx, telemetry.FromEnv(serviceName))
	if err != nil {
		return err
	}
	teardown.AddNonCritical("telemetry", telemetryShutdown)

	reg := health.New()

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", health.LivenessHandler())
	mux.Handle("GET /readyz", reg.ReadinessHandler())

	srv := &http.Server{
		Addr:         ":" + itoa(cfg.HTTPPort),
		Handler:      mux,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}
	teardown.Add("http-server", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	errCh := make(chan error, 1) // buffered: the goroutine must never block on exit
	go func() {
		slog.Info("listening", "addr", srv.Addr, "service", serviceName)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		slog.Info("shutdown signal received, draining",
			"timeout", cfg.ShutdownTimeout.String(),
			"drain_delay", cfg.DrainDelay.String())
	}

	reg.BeginDraining()
	slog.Info("readiness failing, waiting for endpoint removal to propagate",
		"drain_delay", cfg.DrainDelay.String())

	timer := time.NewTimer(cfg.DrainDelay)
	defer timer.Stop()
	<-timer.C

	return teardown.Execute(context.Background())
}

func itoa(i int) string {
	return strconv.Itoa(i)
}
```

Add `"strconv"` to the import block.

- [ ] **Step 11: Verify it builds and runs**

```bash
go build ./services/edge/ingest/...
go run ./services/edge/ingest/cmd/ingest &
sleep 1
curl -s localhost:8080/healthz
curl -s localhost:8080/readyz
kill %1
```

Expected: both return `{"status":"ok",...}`, and the process logs `stopped cleanly` on SIGTERM.

- [ ] **Step 12: Commit**

```bash
git add packages/go/envcfg services/edge/ws-gateway services/edge/ingest
git commit -m "feat(ingest): service skeleton on the shared telemetry, health and shutdown template"
```

---

### Task 10: AMF0 encoding and decoding

**Files:**

- Create: `services/edge/ingest/internal/amf/amf0.go`
- Test: `services/edge/ingest/internal/amf/amf0_test.go`

**Interfaces:**

- Consumes: nothing.
- Produces:
  - `type Value any` — decoded as `float64`, `bool`, `string`, `Object`, `[]Value`, or `nil`
  - `type Property struct { Key string; Value Value }`
  - `type Object []Property` with `Get(key string) (Value, bool)` and `String(key string) string`
  - `func Decode(b []byte) ([]Value, error)`
  - `func DecodeValue(b []byte) (Value, int, error)`
  - `func Encode(dst []byte, values ...Value) ([]byte, error)`

- [ ] **Step 1: Write the failing test**

Create `services/edge/ingest/internal/amf/amf0_test.go`:

```go
package amf_test

import (
	"bytes"
	"testing"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/amf"
)

func TestDecodeScalars(t *testing.T) {
	tests := []struct {
		name string
		in   []byte
		want amf.Value
		n    int
	}{
		{"number", []byte{0x00, 0x40, 0x59, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}, float64(100), 9},
		{"true", []byte{0x01, 0x01}, true, 2},
		{"false", []byte{0x01, 0x00}, false, 2},
		{"string", append([]byte{0x02, 0x00, 0x04}, []byte("live")...), "live", 7},
		{"null", []byte{0x05}, nil, 1},
		{"undefined", []byte{0x06}, nil, 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, n, err := amf.DecodeValue(tt.in)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("value = %#v, want %#v", got, tt.want)
			}
			if n != tt.n {
				t.Errorf("consumed %d bytes, want %d", n, tt.n)
			}
		})
	}
}

func TestDecodeObject(t *testing.T) {
	// { app: "live", objectEncoding: 0 }
	in := []byte{0x03}
	in = append(in, 0x00, 0x03) // key length 3
	in = append(in, []byte("app")...)
	in = append(in, 0x02, 0x00, 0x04)
	in = append(in, []byte("live")...)
	in = append(in, 0x00, 0x0e) // key length 14
	in = append(in, []byte("objectEncoding")...)
	in = append(in, 0x00, 0, 0, 0, 0, 0, 0, 0, 0) // number 0
	in = append(in, 0x00, 0x00, 0x09)             // object end

	got, n, err := amf.DecodeValue(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != len(in) {
		t.Errorf("consumed %d bytes, want %d", n, len(in))
	}

	obj, ok := got.(amf.Object)
	if !ok {
		t.Fatalf("got %T, want amf.Object", got)
	}
	if obj.String("app") != "live" {
		t.Errorf("app = %q, want %q", obj.String("app"), "live")
	}
	// Order is preserved, which is what makes encoding round-trippable.
	if obj[0].Key != "app" || obj[1].Key != "objectEncoding" {
		t.Errorf("key order = %q, %q; want app, objectEncoding", obj[0].Key, obj[1].Key)
	}
}

func TestDecodeECMAArrayUsesTerminatorNotCount(t *testing.T) {
	// An ECMA array whose declared count (99) lies. Real encoders do this;
	// the 0x00 0x00 0x09 terminator is authoritative.
	in := []byte{0x08, 0x00, 0x00, 0x00, 0x63}
	in = append(in, 0x00, 0x08)
	in = append(in, []byte("duration")...)
	in = append(in, 0x00, 0, 0, 0, 0, 0, 0, 0, 0)
	in = append(in, 0x00, 0x00, 0x09)

	got, n, err := amf.DecodeValue(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != len(in) {
		t.Errorf("consumed %d, want %d", n, len(in))
	}
	if _, ok := got.(amf.Object).Get("duration"); !ok {
		t.Error("duration missing")
	}
}

func TestDecodeCommand(t *testing.T) {
	// The shape every command message has: name, transaction id, then
	// zero or more arguments.
	in := []byte{0x02, 0x00, 0x07}
	in = append(in, []byte("connect")...)
	in = append(in, 0x00, 0x3f, 0xf0, 0, 0, 0, 0, 0, 0) // 1.0
	in = append(in, 0x05)                               // null

	values, err := amf.Decode(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(values) != 3 {
		t.Fatalf("got %d values, want 3", len(values))
	}
	if values[0] != "connect" {
		t.Errorf("command = %#v, want connect", values[0])
	}
	if values[1] != float64(1) {
		t.Errorf("transaction id = %#v, want 1", values[1])
	}
}

func TestDecodeShortBuffer(t *testing.T) {
	for _, in := range [][]byte{
		{},
		{0x00, 0x01},                   // truncated number
		{0x02, 0x00, 0x10, 'a'},        // string shorter than its length
		{0x03, 0x00, 0x03, 'a', 'p'},   // object truncated mid-key
	} {
		if _, _, err := amf.DecodeValue(in); err == nil {
			t.Errorf("DecodeValue(%v) = nil error, want an error", in)
		}
	}
}

func TestDecodeUnsupportedMarker(t *testing.T) {
	if _, _, err := amf.DecodeValue([]byte{0x11, 0x00}); err == nil {
		t.Fatal("expected an error for the AMF3 switch marker, got nil")
	}
}

func TestEncodeRoundTrip(t *testing.T) {
	original := []amf.Value{
		"_result",
		float64(1),
		amf.Object{
			{Key: "fmsVer", Value: "FMS/3,5,7,7009"},
			{Key: "capabilities", Value: float64(31)},
		},
		amf.Object{
			{Key: "level", Value: "status"},
			{Key: "code", Value: "NetConnection.Connect.Success"},
			{Key: "objectEncoding", Value: float64(0)},
		},
	}

	encoded, err := amf.Encode(nil, original...)
	if err != nil {
		t.Fatalf("unexpected encode error: %v", err)
	}

	decoded, err := amf.Decode(encoded)
	if err != nil {
		t.Fatalf("unexpected decode error: %v", err)
	}
	if len(decoded) != len(original) {
		t.Fatalf("got %d values, want %d", len(decoded), len(original))
	}
	if decoded[0] != "_result" {
		t.Errorf("name = %#v", decoded[0])
	}
	info, ok := decoded[3].(amf.Object)
	if !ok {
		t.Fatalf("info is %T, want amf.Object", decoded[3])
	}
	if info.String("code") != "NetConnection.Connect.Success" {
		t.Errorf("code = %q", info.String("code"))
	}
}

func TestEncodeStringLength(t *testing.T) {
	encoded, err := amf.Encode(nil, "ab")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []byte{0x02, 0x00, 0x02, 'a', 'b'}
	if !bytes.Equal(encoded, want) {
		t.Fatalf("got % x, want % x", encoded, want)
	}
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `go test ./services/edge/ingest/internal/amf/...`
Expected: FAIL — package does not exist.

- [ ] **Step 3: Implement AMF0**

Create `services/edge/ingest/internal/amf/amf0.go`:

```go
// Package amf implements the subset of AMF0 that RTMP command messages
// use: the scalars, objects, and ECMA arrays that OBS and ffmpeg emit.
//
// AMF3 is deliberately absent. Publishers negotiate objectEncoding 0, and
// implementing a second encoding no client asks for is unapplied work.
package amf

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const (
	markerNumber     = 0x00
	markerBoolean    = 0x01
	markerString     = 0x02
	markerObject     = 0x03
	markerNull       = 0x05
	markerUndefined  = 0x06
	markerECMAArray  = 0x08
	markerObjectEnd  = 0x09
	markerStrictArr  = 0x0a
	markerDate       = 0x0b
	markerLongString = 0x0c
)

// ErrShortBuffer means the buffer ended mid-value. It is expected during
// normal operation only if a peer is malformed.
var ErrShortBuffer = errors.New("amf: buffer too short")

// Value is one decoded AMF0 value: float64, bool, string, Object,
// []Value, or nil for null and undefined.
type Value any

type Property struct {
	Key   string
	Value Value
}

// Object preserves wire order rather than using a map.
//
// Go map iteration is randomised, so a map would make encoded output
// non-deterministic and round-trip tests flaky — and some clients care
// about property order in the connect response.
type Object []Property

func (o Object) Get(key string) (Value, bool) {
	for _, p := range o {
		if p.Key == key {
			return p.Value, true
		}
	}
	return nil, false
}

// String returns the property as a string, or "" if absent or another type.
func (o Object) String(key string) string {
	if v, ok := o.Get(key); ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

// Decode reads every value in b. Command messages are a flat sequence of
// values, so this is the usual entry point.
func Decode(b []byte) ([]Value, error) {
	var values []Value
	for pos := 0; pos < len(b); {
		v, n, err := DecodeValue(b[pos:])
		if err != nil {
			return nil, err
		}
		values = append(values, v)
		pos += n
	}
	return values, nil
}

// DecodeValue reads one value and reports how many bytes it consumed.
func DecodeValue(b []byte) (Value, int, error) {
	if len(b) < 1 {
		return nil, 0, ErrShortBuffer
	}

	switch b[0] {
	case markerNumber:
		if len(b) < 9 {
			return nil, 0, ErrShortBuffer
		}
		return math.Float64frombits(binary.BigEndian.Uint64(b[1:9])), 9, nil

	case markerBoolean:
		if len(b) < 2 {
			return nil, 0, ErrShortBuffer
		}
		return b[1] != 0, 2, nil

	case markerString:
		s, n, err := decodeString(b[1:])
		if err != nil {
			return nil, 0, err
		}
		return s, n + 1, nil

	case markerLongString:
		if len(b) < 5 {
			return nil, 0, ErrShortBuffer
		}
		length := int(binary.BigEndian.Uint32(b[1:5]))
		if len(b) < 5+length {
			return nil, 0, ErrShortBuffer
		}
		return string(b[5 : 5+length]), 5 + length, nil

	case markerNull, markerUndefined:
		return nil, 1, nil

	case markerObject:
		obj, n, err := decodeProperties(b[1:])
		if err != nil {
			return nil, 0, err
		}
		return obj, n + 1, nil

	case markerECMAArray:
		if len(b) < 5 {
			return nil, 0, ErrShortBuffer
		}
		// The 4-byte associative count is advisory and real encoders get
		// it wrong. The 0x00 0x00 0x09 terminator is authoritative.
		obj, n, err := decodeProperties(b[5:])
		if err != nil {
			return nil, 0, err
		}
		return obj, n + 5, nil

	case markerStrictArr:
		if len(b) < 5 {
			return nil, 0, ErrShortBuffer
		}
		count := int(binary.BigEndian.Uint32(b[1:5]))
		pos := 5
		items := make([]Value, 0, min(count, 64))
		for i := 0; i < count; i++ {
			v, n, err := DecodeValue(b[pos:])
			if err != nil {
				return nil, 0, err
			}
			items = append(items, v)
			pos += n
		}
		return items, pos, nil

	case markerDate:
		// float64 milliseconds followed by an int16 timezone that the
		// specification says to ignore.
		if len(b) < 11 {
			return nil, 0, ErrShortBuffer
		}
		return math.Float64frombits(binary.BigEndian.Uint64(b[1:9])), 11, nil

	default:
		return nil, 0, fmt.Errorf("amf: unsupported marker 0x%02x", b[0])
	}
}

func decodeString(b []byte) (string, int, error) {
	if len(b) < 2 {
		return "", 0, ErrShortBuffer
	}
	length := int(binary.BigEndian.Uint16(b[0:2]))
	if len(b) < 2+length {
		return "", 0, ErrShortBuffer
	}
	return string(b[2 : 2+length]), 2 + length, nil
}

func decodeProperties(b []byte) (Object, int, error) {
	var obj Object
	pos := 0
	for {
		if len(b[pos:]) < 3 {
			return nil, 0, ErrShortBuffer
		}
		if b[pos] == 0x00 && b[pos+1] == 0x00 && b[pos+2] == markerObjectEnd {
			return obj, pos + 3, nil
		}

		key, n, err := decodeString(b[pos:])
		if err != nil {
			return nil, 0, err
		}
		pos += n

		val, n, err := DecodeValue(b[pos:])
		if err != nil {
			return nil, 0, err
		}
		pos += n

		obj = append(obj, Property{Key: key, Value: val})
	}
}

// Encode appends the AMF0 encoding of every value to dst.
func Encode(dst []byte, values ...Value) ([]byte, error) {
	var err error
	for _, v := range values {
		dst, err = encodeValue(dst, v)
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func encodeValue(dst []byte, v Value) ([]byte, error) {
	switch t := v.(type) {
	case nil:
		return append(dst, markerNull), nil

	case bool:
		b := byte(0)
		if t {
			b = 1
		}
		return append(dst, markerBoolean, b), nil

	case float64:
		dst = append(dst, markerNumber)
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], math.Float64bits(t))
		return append(dst, buf[:]...), nil

	case int:
		return encodeValue(dst, float64(t))

	case string:
		if len(t) > 0xFFFF {
			dst = append(dst, markerLongString)
			var buf [4]byte
			binary.BigEndian.PutUint32(buf[:], uint32(len(t)))
			dst = append(dst, buf[:]...)
			return append(dst, t...), nil
		}
		dst = append(dst, markerString)
		return appendShortString(dst, t), nil

	case Object:
		dst = append(dst, markerObject)
		var err error
		for _, p := range t {
			// Property keys carry no type marker.
			dst = appendShortString(dst, p.Key)
			dst, err = encodeValue(dst, p.Value)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, 0x00, 0x00, markerObjectEnd), nil

	default:
		return nil, fmt.Errorf("amf: cannot encode %T", v)
	}
}

func appendShortString(dst []byte, s string) []byte {
	var buf [2]byte
	binary.BigEndian.PutUint16(buf[:], uint16(len(s)))
	dst = append(dst, buf[:]...)
	return append(dst, s...)
}
```

- [ ] **Step 4: Run it to verify it passes**

Run: `go test ./services/edge/ingest/internal/amf/... -race -count=1 -v`
Expected: PASS — 8 test functions.

- [ ] **Step 5: Commit**

```bash
git add services/edge/ingest/internal/amf
git commit -m "feat(ingest): AMF0 decoder and encoder for RTMP command messages"
```

---

### Task 11: The handshake

**Files:**

- Create: `services/edge/ingest/internal/rtmp/handshake.go`
- Test: `services/edge/ingest/internal/rtmp/handshake_test.go`
- Create: `services/edge/ingest/internal/rtmp/testdata/capture.go` (build-tagged `ignore`)
- Create: `services/edge/ingest/internal/rtmp/testdata/obs_c0c1.bin`
- Create: `services/edge/ingest/internal/rtmp/testdata/ffmpeg_c0c1.bin`

**Interfaces:**

- Consumes: nothing.
- Produces: `func Handshake(rw io.ReadWriter) error`

**Scope note:** this implements the **simple** handshake only. See "Plan-level deviations" at the top of this document for why, and what the fixtures buy if that ever needs revisiting.

- [ ] **Step 1: Write the capture tool**

Create `services/edge/ingest/internal/rtmp/testdata/capture.go`:

```go
//go:build ignore

// Command capture records the first 1537 bytes (C0+C1) that a real RTMP
// client sends, so the handshake decoder can be tested against encoders
// rather than against assumptions.
//
// Usage:
//
//	go run capture.go obs_c0c1.bin
//
// then point OBS at rtmp://localhost:1935/live and press Start Streaming.
// The client will report a failure — that is expected, this tool hangs up
// after reading.
package main

import (
	"fmt"
	"io"
	"net"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: go run capture.go <output.bin>")
		os.Exit(2)
	}

	ln, err := net.Listen("tcp", ":1935")
	if err != nil {
		panic(err)
	}
	defer ln.Close()

	fmt.Println("listening on :1935 — start your encoder now")
	conn, err := ln.Accept()
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	buf := make([]byte, 1537)
	if _, err := io.ReadFull(conn, buf); err != nil {
		panic(err)
	}
	if err := os.WriteFile(os.Args[1], buf, 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("wrote %s: version=%d\n", os.Args[1], buf[0])
}
```

- [ ] **Step 2: Capture the fixtures**

```bash
cd services/edge/ingest/internal/rtmp/testdata

# ffmpeg — deterministic, always available
go run capture.go ffmpeg_c0c1.bin &
sleep 1
ffmpeg -loglevel error -f lavfi -i testsrc=size=320x240:rate=30 \
       -t 1 -c:v libx264 -f flv rtmp://localhost:1935/live/test || true
wait

# OBS — start it, set the server to rtmp://localhost:1935/live, any key
go run capture.go obs_c0c1.bin
```

Confirm both files are exactly 1537 bytes and start with `0x03`:

```bash
ls -l *_c0c1.bin
xxd -l 1 ffmpeg_c0c1.bin obs_c0c1.bin
```

If OBS is not installed, commit the ffmpeg fixture and open a follow-up; the ffmpeg fixture alone still exercises every branch below.

- [ ] **Step 3: Write the failing test**

Create `services/edge/ingest/internal/rtmp/handshake_test.go`:

```go
package rtmp_test

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/rtmp"
)

const handshakeSize = 1536

// rw pairs a reader over what the client sends with a buffer capturing
// what the server writes.
type rw struct {
	in  *bytes.Reader
	out bytes.Buffer
}

func (x *rw) Read(p []byte) (int, error)  { return x.in.Read(p) }
func (x *rw) Write(p []byte) (int, error) { return x.out.Write(p) }

func clientBytes(c1 []byte) []byte {
	buf := make([]byte, 0, 1+handshakeSize*2)
	buf = append(buf, 0x03)
	buf = append(buf, c1...)
	// C2 — clients echo S1, but the server has not sent one yet at the
	// time this fixture is built, so any 1536 bytes will do.
	buf = append(buf, bytes.Repeat([]byte{0xAA}, handshakeSize)...)
	return buf
}

func TestHandshakeCompletes(t *testing.T) {
	c1 := bytes.Repeat([]byte{0x42}, handshakeSize)
	conn := &rw{in: bytes.NewReader(clientBytes(c1))}

	if err := rtmp.Handshake(conn); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := conn.out.Bytes()
	if len(got) != 1+handshakeSize*2 {
		t.Fatalf("wrote %d bytes, want %d", len(got), 1+handshakeSize*2)
	}
	if got[0] != 0x03 {
		t.Errorf("S0 = %d, want 3", got[0])
	}

	s2 := got[1+handshakeSize:]
	if !bytes.Equal(s2, c1) {
		t.Error("S2 must echo C1 — clients that verify it will hang up otherwise")
	}
}

func TestHandshakeS1IsNotAllZero(t *testing.T) {
	conn := &rw{in: bytes.NewReader(clientBytes(bytes.Repeat([]byte{0x42}, handshakeSize)))}
	if err := rtmp.Handshake(conn); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// The first 8 bytes are time and zero fields; the remainder is random.
	random := conn.out.Bytes()[1+8 : 1+handshakeSize]
	if bytes.Equal(random, make([]byte, len(random))) {
		t.Error("S1 random payload is all zero")
	}
}

func TestHandshakeRejectsUnknownVersion(t *testing.T) {
	buf := clientBytes(bytes.Repeat([]byte{0x42}, handshakeSize))
	buf[0] = 0x06 // RTMPE

	err := rtmp.Handshake(&rw{in: bytes.NewReader(buf)})
	if err == nil {
		t.Fatal("expected an error for version 6, got nil")
	}
}

func TestHandshakeRejectsTruncatedInput(t *testing.T) {
	err := rtmp.Handshake(&rw{in: bytes.NewReader([]byte{0x03, 0x00, 0x01})})
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("error = %v, want it to wrap io.ErrUnexpectedEOF", err)
	}
}

// The point of the fixtures: prove the decoder accepts what real
// encoders actually send, not what the specification says they should.
func TestHandshakeAcceptsRealClients(t *testing.T) {
	matches, err := filepath.Glob(filepath.Join("testdata", "*_c0c1.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) == 0 {
		t.Skip("no capture fixtures present")
	}

	for _, path := range matches {
		t.Run(filepath.Base(path), func(t *testing.T) {
			c0c1, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if len(c0c1) != 1+handshakeSize {
				t.Fatalf("fixture is %d bytes, want %d", len(c0c1), 1+handshakeSize)
			}

			input := append([]byte{}, c0c1...)
			input = append(input, bytes.Repeat([]byte{0x00}, handshakeSize)...)

			if err := rtmp.Handshake(&rw{in: bytes.NewReader(input)}); err != nil {
				t.Fatalf("real client handshake rejected: %v", err)
			}
		})
	}
}
```

- [ ] **Step 4: Run it to verify it fails**

Run: `go test ./services/edge/ingest/internal/rtmp/...`
Expected: FAIL — `undefined: rtmp.Handshake`.

- [ ] **Step 5: Implement the handshake**

Create `services/edge/ingest/internal/rtmp/handshake.go`:

```go
// Package rtmp implements the publish side of RTMP: handshake, chunk
// stream framing, and the command messages an encoder sends to start and
// stop a broadcast. The playback side is deliberately absent.
package rtmp

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
)

const (
	// protocolVersion is the RTMP version byte. 6 is RTMPE (encrypted),
	// which this server does not implement.
	protocolVersion = 0x03

	// HandshakeSize is the fixed length of C1, C2, S1 and S2.
	HandshakeSize = 1536
)

// Handshake performs the server side of the RTMP simple handshake:
// read C0+C1, write S0+S1+S2, read C2.
//
// Only the simple variant is implemented. The digest ("complex")
// handshake exists because Flash Player required HMAC-signed handshakes;
// OBS and ffmpeg both interoperate with a plain echo. See the plan's
// deviation note.
func Handshake(rw io.ReadWriter) error {
	c0c1 := make([]byte, 1+HandshakeSize)
	if _, err := io.ReadFull(rw, c0c1); err != nil {
		return fmt.Errorf("rtmp: read C0+C1: %w", err)
	}
	if c0c1[0] != protocolVersion {
		return fmt.Errorf("rtmp: unsupported protocol version %d (only %d is supported)", c0c1[0], protocolVersion)
	}
	c1 := c0c1[1:]

	s0s1s2 := make([]byte, 1+HandshakeSize*2)
	s0s1s2[0] = protocolVersion

	s1 := s0s1s2[1 : 1+HandshakeSize]
	// time and zero fields stay zero; only the random payload matters.
	binary.BigEndian.PutUint32(s1[0:4], 0)
	binary.BigEndian.PutUint32(s1[4:8], 0)
	if _, err := rand.Read(s1[8:]); err != nil {
		return fmt.Errorf("rtmp: generate S1: %w", err)
	}

	// S2 echoes C1 verbatim. Clients that validate the echo hang up on a
	// mismatch, and the cost of getting it right is a copy.
	copy(s0s1s2[1+HandshakeSize:], c1)

	if _, err := rw.Write(s0s1s2); err != nil {
		return fmt.Errorf("rtmp: write S0+S1+S2: %w", err)
	}

	c2 := make([]byte, HandshakeSize)
	if _, err := io.ReadFull(rw, c2); err != nil {
		return fmt.Errorf("rtmp: read C2: %w", err)
	}

	// C2 is read but not validated. It should echo S1, and clients are
	// inconsistent about the time fields; rejecting a mismatch breaks
	// real encoders in exchange for no security property, since the
	// handshake is unauthenticated either way. Authentication is the
	// stream key's job.
	return nil
}
```

- [ ] **Step 6: Run it to verify it passes**

Run: `go test ./services/edge/ingest/internal/rtmp/... -race -count=1 -v`
Expected: PASS — including `TestHandshakeAcceptsRealClients` against the captured fixtures.

- [ ] **Step 7: Commit**

```bash
git add services/edge/ingest/internal/rtmp
git commit -m "feat(ingest): RTMP simple handshake with real-encoder fixtures"
```

---

### Task 12: Chunk stream decoding

**Files:**

- Create: `services/edge/ingest/internal/rtmp/chunk.go`
- Test: `services/edge/ingest/internal/rtmp/chunk_test.go`

**Interfaces:**

- Consumes: nothing.
- Produces:
  - `type Message struct { Timestamp uint32; TypeID uint8; StreamID uint32; Payload []byte }`
  - `func NewChunkReader(r io.Reader) *ChunkReader`
  - `(*ChunkReader).ReadMessage() (*Message, error)`
  - `(*ChunkReader).SetChunkSize(size uint32) error`
  - `(*ChunkReader).BytesRead() uint32`
  - message type constants: `MsgSetChunkSize=1`, `MsgAbort=2`, `MsgAck=3`, `MsgUserControl=4`, `MsgWindowAckSize=5`, `MsgSetPeerBandwidth=6`, `MsgAudio=8`, `MsgVideo=9`, `MsgDataAMF0=18`, `MsgCommandAMF0=20`

- [ ] **Step 1: Write the failing test**

Create `services/edge/ingest/internal/rtmp/chunk_test.go`:

```go
package rtmp_test

import (
	"bytes"
	"testing"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/rtmp"
)

// chunk builds one chunk: format, chunk stream id, header bytes, payload.
func chunk(format byte, csid byte, header []byte, payload []byte) []byte {
	out := []byte{format<<6 | csid}
	out = append(out, header...)
	return append(out, payload...)
}

func fmt0Header(timestamp uint32, length uint32, typeID byte, streamID uint32) []byte {
	h := make([]byte, 11)
	h[0], h[1], h[2] = byte(timestamp>>16), byte(timestamp>>8), byte(timestamp)
	h[3], h[4], h[5] = byte(length>>16), byte(length>>8), byte(length)
	h[6] = typeID
	h[7], h[8], h[9], h[10] = byte(streamID), byte(streamID>>8), byte(streamID>>16), byte(streamID>>24)
	return h
}

func TestReadSingleChunkMessage(t *testing.T) {
	payload := []byte("hello rtmp")
	in := chunk(0, 3, fmt0Header(1000, uint32(len(payload)), rtmp.MsgCommandAMF0, 0), payload)

	msg, err := rtmp.NewChunkReader(bytes.NewReader(in)).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if msg.Timestamp != 1000 {
		t.Errorf("Timestamp = %d, want 1000", msg.Timestamp)
	}
	if msg.TypeID != rtmp.MsgCommandAMF0 {
		t.Errorf("TypeID = %d, want %d", msg.TypeID, rtmp.MsgCommandAMF0)
	}
	if !bytes.Equal(msg.Payload, payload) {
		t.Errorf("Payload = %q, want %q", msg.Payload, payload)
	}
}

func TestReadMessageSplitAcrossChunks(t *testing.T) {
	// 200 bytes at the default 128-byte chunk size: one fmt-0 chunk of
	// 128 and one fmt-3 continuation of 72.
	payload := bytes.Repeat([]byte{0x5A}, 200)

	in := chunk(0, 3, fmt0Header(0, 200, rtmp.MsgAudio, 1), payload[:128])
	in = append(in, chunk(3, 3, nil, payload[128:])...)

	msg, err := rtmp.NewChunkReader(bytes.NewReader(in)).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(msg.Payload) != 200 {
		t.Fatalf("Payload length = %d, want 200", len(msg.Payload))
	}
	if !bytes.Equal(msg.Payload, payload) {
		t.Error("reassembled payload does not match")
	}
}

func TestSetChunkSizeChangesFraming(t *testing.T) {
	payload := bytes.Repeat([]byte{0x01}, 300)
	in := chunk(0, 3, fmt0Header(0, 300, rtmp.MsgVideo, 1), payload)

	r := rtmp.NewChunkReader(bytes.NewReader(in))
	if err := r.SetChunkSize(4096); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// At 4096 the whole 300-byte payload arrives in one chunk. A reader
	// still assuming 128 would misparse the 129th byte as a chunk header
	// — this is what OBS triggers, since it negotiates 4096 immediately.
	msg, err := r.ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(msg.Payload) != 300 {
		t.Fatalf("Payload length = %d, want 300", len(msg.Payload))
	}
}

func TestFormat1ReusesLengthAndType(t *testing.T) {
	first := bytes.Repeat([]byte{0x11}, 10)
	second := bytes.Repeat([]byte{0x22}, 10)

	in := chunk(0, 4, fmt0Header(100, 10, rtmp.MsgAudio, 1), first)
	// fmt 1: 3-byte delta, 3-byte length, 1-byte type
	h := []byte{0x00, 0x00, 0x40, 0x00, 0x00, 0x0A, rtmp.MsgAudio}
	in = append(in, chunk(1, 4, h, second)...)

	r := rtmp.NewChunkReader(bytes.NewReader(in))
	if _, err := r.ReadMessage(); err != nil {
		t.Fatalf("first message: %v", err)
	}
	msg, err := r.ReadMessage()
	if err != nil {
		t.Fatalf("second message: %v", err)
	}

	if msg.Timestamp != 164 { // 100 + 0x40
		t.Errorf("Timestamp = %d, want 164 — format 1 timestamps are deltas", msg.Timestamp)
	}
	if msg.StreamID != 1 {
		t.Errorf("StreamID = %d, want 1 — format 1 inherits it", msg.StreamID)
	}
}

func TestExtendedTimestamp(t *testing.T) {
	payload := []byte("x")
	h := fmt0Header(0xFFFFFF, 1, rtmp.MsgVideo, 1)
	in := []byte{0<<6 | 3}
	in = append(in, h...)
	in = append(in, 0x01, 0x00, 0x00, 0x00) // extended timestamp 16777216
	in = append(in, payload...)

	msg, err := rtmp.NewChunkReader(bytes.NewReader(in)).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.Timestamp != 0x01000000 {
		t.Errorf("Timestamp = %d, want %d", msg.Timestamp, 0x01000000)
	}
}

func TestExtendedChunkStreamIDs(t *testing.T) {
	payload := []byte("y")

	// csid 0 means "one more byte, plus 64".
	in := []byte{0<<6 | 0, 100}
	in = append(in, fmt0Header(0, 1, rtmp.MsgAudio, 1)...)
	in = append(in, payload...)

	msg, err := rtmp.NewChunkReader(bytes.NewReader(in)).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !bytes.Equal(msg.Payload, payload) {
		t.Errorf("Payload = %q", msg.Payload)
	}
}

func TestRejectsAbsurdMessageLength(t *testing.T) {
	// A 16 MB declared length with no data behind it. Without a cap this
	// allocates 16 MB per connection on a peer's say-so.
	in := chunk(0, 3, fmt0Header(0, 16<<20, rtmp.MsgVideo, 1), nil)

	if _, err := rtmp.NewChunkReader(bytes.NewReader(in)).ReadMessage(); err == nil {
		t.Fatal("expected an error for an oversized message, got nil")
	}
}

func TestBytesReadTracksEverything(t *testing.T) {
	payload := []byte("hello")
	in := chunk(0, 3, fmt0Header(0, uint32(len(payload)), rtmp.MsgCommandAMF0, 0), payload)

	r := rtmp.NewChunkReader(bytes.NewReader(in))
	if _, err := r.ReadMessage(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Acknowledgements are byte counts of everything received, headers
	// included. Undercount and the client's window never clears.
	if got := r.BytesRead(); got != uint32(len(in)) {
		t.Errorf("BytesRead = %d, want %d", got, len(in))
	}
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `go test ./services/edge/ingest/internal/rtmp/...`
Expected: FAIL — `undefined: rtmp.NewChunkReader`.

- [ ] **Step 3: Implement the chunk reader**

Create `services/edge/ingest/internal/rtmp/chunk.go`:

```go
package rtmp

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
)

// RTMP message type ids.
const (
	MsgSetChunkSize     uint8 = 1
	MsgAbort            uint8 = 2
	MsgAck              uint8 = 3
	MsgUserControl      uint8 = 4
	MsgWindowAckSize    uint8 = 5
	MsgSetPeerBandwidth uint8 = 6
	MsgAudio            uint8 = 8
	MsgVideo            uint8 = 9
	MsgDataAMF0         uint8 = 18
	MsgCommandAMF0      uint8 = 20
)

const (
	// defaultChunkSize is what the protocol mandates until a peer sends
	// Set Chunk Size. OBS raises it to 4096 during connect.
	defaultChunkSize uint32 = 128

	// maxChunkSize bounds what a peer may negotiate. The specification
	// permits values up to 0x7FFFFFFF; honouring that would let a peer
	// make us allocate 2 GB.
	maxChunkSize uint32 = 1 << 20

	// maxMessageSize caps one reassembled message. A keyframe at 4.5 Mbps
	// is well under a megabyte; 8 MB is generous and still bounded.
	maxMessageSize uint32 = 8 << 20

	// maxChunkStreams bounds the per-connection stream table so a peer
	// cannot exhaust memory by cycling chunk stream ids.
	maxChunkStreams = 64
)

// Message is one reassembled RTMP message.
type Message struct {
	Timestamp uint32
	TypeID    uint8
	StreamID  uint32
	Payload   []byte
}

// chunkStream is the per-csid decoding state. RTMP headers are
// differential: format 1, 2 and 3 chunks inherit fields from the previous
// chunk on the same stream, so this state is not an optimisation — it is
// required to decode at all.
type chunkStream struct {
	timestamp   uint32
	delta       uint32
	length      uint32
	typeID      uint8
	streamID    uint32
	hasExtended bool
	payload     []byte
}

// ChunkReader reassembles messages from a chunk stream. It is not safe
// for concurrent use; one connection owns one reader on one goroutine.
type ChunkReader struct {
	r         *bufio.Reader
	chunkSize uint32
	streams   map[uint32]*chunkStream
	bytesRead uint32
}

func NewChunkReader(r io.Reader) *ChunkReader {
	return &ChunkReader{
		r:         bufio.NewReaderSize(r, 64*1024),
		chunkSize: defaultChunkSize,
		streams:   make(map[uint32]*chunkStream),
	}
}

// SetChunkSize applies a peer's Set Chunk Size. Called by the connection
// loop when it decodes that message; getting this wrong makes every
// subsequent read misparse.
func (cr *ChunkReader) SetChunkSize(size uint32) error {
	if size == 0 || size > maxChunkSize {
		return fmt.Errorf("rtmp: peer requested chunk size %d, want (0,%d]", size, maxChunkSize)
	}
	cr.chunkSize = size
	return nil
}

// BytesRead is every byte consumed from the peer, headers included. The
// acknowledgement window is denominated in these.
func (cr *ChunkReader) BytesRead() uint32 { return cr.bytesRead }

// ReadMessage returns the next complete message, reading as many chunks
// as it takes.
func (cr *ChunkReader) ReadMessage() (*Message, error) {
	for {
		msg, err := cr.readChunk()
		if err != nil {
			return nil, err
		}
		if msg != nil {
			return msg, nil
		}
	}
}

func (cr *ChunkReader) readChunk() (*Message, error) {
	b0, err := cr.readByte()
	if err != nil {
		return nil, err
	}

	format := b0 >> 6
	csid := uint32(b0 & 0x3F)
	switch csid {
	case 0:
		b, err := cr.readByte()
		if err != nil {
			return nil, err
		}
		csid = uint32(b) + 64
	case 1:
		var b [2]byte
		if err := cr.readFull(b[:]); err != nil {
			return nil, err
		}
		csid = uint32(binary.LittleEndian.Uint16(b[:])) + 64
	}

	cs, ok := cr.streams[csid]
	if !ok {
		if len(cr.streams) >= maxChunkStreams {
			return nil, fmt.Errorf("rtmp: more than %d chunk streams on one connection", maxChunkStreams)
		}
		cs = &chunkStream{}
		cr.streams[csid] = cs
	}

	var ts uint32
	switch format {
	case 0:
		var h [11]byte
		if err := cr.readFull(h[:]); err != nil {
			return nil, err
		}
		ts = uint24(h[0:3])
		cs.length = uint24(h[3:6])
		cs.typeID = h[6]
		cs.streamID = binary.LittleEndian.Uint32(h[7:11])
		cs.delta = 0
	case 1:
		var h [7]byte
		if err := cr.readFull(h[:]); err != nil {
			return nil, err
		}
		ts = uint24(h[0:3])
		cs.length = uint24(h[3:6])
		cs.typeID = h[6]
	case 2:
		var h [3]byte
		if err := cr.readFull(h[:]); err != nil {
			return nil, err
		}
		ts = uint24(h[0:3])
	case 3:
		// Everything is inherited.
	}

	if format != 3 {
		cs.hasExtended = ts == 0xFFFFFF
	}
	if cs.hasExtended {
		// Continuation chunks repeat the extended timestamp. The
		// specification is ambiguous here and implementations differ;
		// OBS and ffmpeg both repeat it, and reading it when it is
		// absent would desynchronise the stream — which is why
		// hasExtended is sticky per chunk stream rather than per chunk.
		var ext [4]byte
		if err := cr.readFull(ext[:]); err != nil {
			return nil, err
		}
		ts = binary.BigEndian.Uint32(ext[:])
	}

	switch format {
	case 0:
		cs.timestamp = ts
	case 1, 2:
		cs.delta = ts
		cs.timestamp += ts
	case 3:
		// A format-3 chunk that begins a new message repeats the previous
		// delta; one that continues a message adds nothing.
		if len(cs.payload) == 0 {
			cs.timestamp += cs.delta
		}
	}

	if cs.length > maxMessageSize {
		return nil, fmt.Errorf("rtmp: message length %d exceeds the %d byte cap", cs.length, maxMessageSize)
	}

	if cs.payload == nil {
		cs.payload = make([]byte, 0, cs.length)
	}

	remaining := cs.length - uint32(len(cs.payload))
	n := remaining
	if n > cr.chunkSize {
		n = cr.chunkSize
	}

	buf := make([]byte, n)
	if err := cr.readFull(buf); err != nil {
		return nil, err
	}
	cs.payload = append(cs.payload, buf...)

	if uint32(len(cs.payload)) < cs.length {
		return nil, nil // more chunks to come
	}

	msg := &Message{
		Timestamp: cs.timestamp,
		TypeID:    cs.typeID,
		StreamID:  cs.streamID,
		Payload:   cs.payload,
	}
	cs.payload = nil
	return msg, nil
}

func (cr *ChunkReader) readByte() (byte, error) {
	b, err := cr.r.ReadByte()
	if err != nil {
		return 0, err
	}
	cr.bytesRead++
	return b, nil
}

func (cr *ChunkReader) readFull(p []byte) error {
	n, err := io.ReadFull(cr.r, p)
	cr.bytesRead += uint32(n)
	return err
}

func uint24(b []byte) uint32 {
	return uint32(b[0])<<16 | uint32(b[1])<<8 | uint32(b[2])
}
```

- [ ] **Step 4: Run it to verify it passes**

Run: `go test ./services/edge/ingest/internal/rtmp/... -race -count=1 -v`
Expected: PASS — 8 chunk tests plus the handshake tests from Task 11.

- [ ] **Step 5: Commit**

```bash
git add services/edge/ingest/internal/rtmp
git commit -m "feat(ingest): RTMP chunk stream decoding with bounded allocation"
```

---

### Task 13: Writing chunks, protocol control messages, and the acknowledgement window

**Files:**

- Create: `services/edge/ingest/internal/rtmp/control.go`
- Test: `services/edge/ingest/internal/rtmp/control_test.go`

**Interfaces:**

- Consumes: `Message`, message type constants (Task 12).
- Produces:
  - `func NewChunkWriter(w io.Writer) *ChunkWriter`
  - `(*ChunkWriter).WriteMessage(csid uint32, msg Message) error`
  - `(*ChunkWriter).SetChunkSize(size uint32) error`
  - `(*ChunkWriter).Flush() error`
  - `(*ChunkWriter).SendWindowAckSize(size uint32) error`
  - `(*ChunkWriter).SendSetPeerBandwidth(size uint32, limitType byte) error`
  - `(*ChunkWriter).SendSetChunkSize(size uint32) error`
  - `(*ChunkWriter).SendAck(sequenceNumber uint32) error`
  - `(*ChunkWriter).SendStreamBegin(streamID uint32) error`
  - `type AckWindow struct{}` with `func NewAckWindow(size uint32) *AckWindow` and `(*AckWindow).Due(bytesRead uint32) bool`

**Why this task is not a footnote:** a server that never acknowledges works for roughly ninety seconds and then stalls, with no error on either side. The client stops sending once its unacknowledged window fills. It is the single most confusing failure in a hand-rolled RTMP server, so it gets its own tests.

- [ ] **Step 1: Write the failing test**

Create `services/edge/ingest/internal/rtmp/control_test.go`:

```go
package rtmp_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/rtmp"
)

func TestWriteMessageRoundTrips(t *testing.T) {
	var buf bytes.Buffer

	w := rtmp.NewChunkWriter(&buf)
	payload := []byte("round trip")
	if err := w.WriteMessage(3, rtmp.Message{
		Timestamp: 42,
		TypeID:    rtmp.MsgCommandAMF0,
		StreamID:  0,
		Payload:   payload,
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg, err := rtmp.NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.Timestamp != 42 || msg.TypeID != rtmp.MsgCommandAMF0 {
		t.Errorf("header = %+v", msg)
	}
	if !bytes.Equal(msg.Payload, payload) {
		t.Errorf("Payload = %q, want %q", msg.Payload, payload)
	}
}

func TestWriteMessageSplitsAtChunkSize(t *testing.T) {
	var buf bytes.Buffer
	w := rtmp.NewChunkWriter(&buf)

	payload := bytes.Repeat([]byte{0x7E}, 500) // 4 chunks at the 128 default
	if err := w.WriteMessage(4, rtmp.Message{TypeID: rtmp.MsgVideo, StreamID: 1, Payload: payload}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg, err := rtmp.NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !bytes.Equal(msg.Payload, payload) {
		t.Fatalf("payload did not survive chunking: got %d bytes, want %d", len(msg.Payload), len(payload))
	}
}

func TestProtocolControlMessages(t *testing.T) {
	tests := []struct {
		name   string
		send   func(*rtmp.ChunkWriter) error
		typeID uint8
		body   []byte
	}{
		{
			name:   "window acknowledgement size",
			send:   func(w *rtmp.ChunkWriter) error { return w.SendWindowAckSize(2500000) },
			typeID: rtmp.MsgWindowAckSize,
			body:   be32(2500000),
		},
		{
			name:   "acknowledgement",
			send:   func(w *rtmp.ChunkWriter) error { return w.SendAck(123456) },
			typeID: rtmp.MsgAck,
			body:   be32(123456),
		},
		{
			name:   "set chunk size",
			send:   func(w *rtmp.ChunkWriter) error { return w.SendSetChunkSize(4096) },
			typeID: rtmp.MsgSetChunkSize,
			body:   be32(4096),
		},
		{
			name:   "set peer bandwidth",
			send:   func(w *rtmp.ChunkWriter) error { return w.SendSetPeerBandwidth(2500000, 2) },
			typeID: rtmp.MsgSetPeerBandwidth,
			body:   append(be32(2500000), 0x02),
		},
		{
			name:   "stream begin",
			send:   func(w *rtmp.ChunkWriter) error { return w.SendStreamBegin(1) },
			typeID: rtmp.MsgUserControl,
			body:   append([]byte{0x00, 0x00}, be32(1)...), // event type 0, stream id
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			w := rtmp.NewChunkWriter(&buf)
			if err := tt.send(w); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if err := w.Flush(); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			msg, err := rtmp.NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if msg.TypeID != tt.typeID {
				t.Errorf("TypeID = %d, want %d", msg.TypeID, tt.typeID)
			}
			if !bytes.Equal(msg.Payload, tt.body) {
				t.Errorf("Payload = % x, want % x", msg.Payload, tt.body)
			}
		})
	}
}

func TestSetChunkSizeAppliesToSubsequentWrites(t *testing.T) {
	var buf bytes.Buffer
	w := rtmp.NewChunkWriter(&buf)

	if err := w.SetChunkSize(4096); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	payload := bytes.Repeat([]byte{0x01}, 500)
	if err := w.WriteMessage(4, rtmp.Message{TypeID: rtmp.MsgVideo, StreamID: 1, Payload: payload}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	r := rtmp.NewChunkReader(bytes.NewReader(buf.Bytes()))
	if err := r.SetChunkSize(4096); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	msg, err := r.ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(msg.Payload) != 500 {
		t.Fatalf("Payload length = %d, want 500", len(msg.Payload))
	}
}

func TestAckWindow(t *testing.T) {
	w := rtmp.NewAckWindow(1000)

	if w.Due(500) {
		t.Error("Due(500) = true with a 1000-byte window, want false")
	}
	if !w.Due(1000) {
		t.Error("Due(1000) = false, want true — the window is full")
	}
	// Having acknowledged at 1000, the next is due at 2000.
	if w.Due(1500) {
		t.Error("Due(1500) = true, want false — only 500 bytes since the last ack")
	}
	if !w.Due(2000) {
		t.Error("Due(2000) = false, want true")
	}
}

func TestAckWindowSurvivesCounterWrap(t *testing.T) {
	// BytesRead is a uint32 and a long broadcast wraps it. If Due() used
	// naive subtraction the acknowledgements would stop for 4 GB and the
	// publisher would stall.
	w := rtmp.NewAckWindow(1000)
	if !w.Due(4_294_967_000) {
		t.Fatal("expected an ack near the top of the range")
	}
	if !w.Due(500) { // wrapped
		t.Error("Due after wrap = false, want true")
	}
}

func be32(v uint32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, v)
	return b
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `go test ./services/edge/ingest/internal/rtmp/...`
Expected: FAIL — `undefined: rtmp.NewChunkWriter`.

- [ ] **Step 3: Implement the writer and the acknowledgement window**

Create `services/edge/ingest/internal/rtmp/control.go`:

```go
package rtmp

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"sync"
)

// Chunk stream ids by convention: 2 carries protocol control messages,
// 3 carries commands.
const (
	csidControl uint32 = 2
	csidCommand uint32 = 3
)

// userControlStreamBegin is user control event type 0.
const userControlStreamBegin uint16 = 0

// ChunkWriter serialises messages onto a connection.
//
// Writes are mutex-guarded because the connection goroutine and the
// acknowledgement path both write, and interleaving two messages' chunks
// would corrupt the stream irrecoverably.
type ChunkWriter struct {
	mu        sync.Mutex
	w         *bufio.Writer
	chunkSize uint32
}

func NewChunkWriter(w io.Writer) *ChunkWriter {
	return &ChunkWriter{
		w:         bufio.NewWriterSize(w, 64*1024),
		chunkSize: defaultChunkSize,
	}
}

// SetChunkSize changes the size used for subsequent writes. Send the
// peer a Set Chunk Size message first, or it will misparse everything
// after.
func (cw *ChunkWriter) SetChunkSize(size uint32) error {
	if size == 0 || size > maxChunkSize {
		return fmt.Errorf("rtmp: chunk size %d out of range (0,%d]", size, maxChunkSize)
	}
	cw.mu.Lock()
	defer cw.mu.Unlock()
	cw.chunkSize = size
	return nil
}

func (cw *ChunkWriter) Flush() error {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	return cw.w.Flush()
}

// WriteMessage writes msg as a format-0 chunk followed by format-3
// continuations.
//
// Always format 0: the differential formats save a handful of bytes per
// message on a path that carries kilobytes, and getting their inherited
// state wrong is a decoding bug on the far end. Not worth it.
func (cw *ChunkWriter) WriteMessage(csid uint32, msg Message) error {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	return cw.writeMessageLocked(csid, msg)
}

func (cw *ChunkWriter) writeMessageLocked(csid uint32, msg Message) error {
	if csid < 2 || csid > 63 {
		// Only the single-byte form is emitted; nothing here needs more.
		return fmt.Errorf("rtmp: chunk stream id %d out of the supported range [2,63]", csid)
	}

	timestamp := msg.Timestamp
	extended := timestamp >= 0xFFFFFF

	header := make([]byte, 0, 16)
	header = append(header, byte(csid)) // format 0

	if extended {
		header = append(header, 0xFF, 0xFF, 0xFF)
	} else {
		header = append(header, byte(timestamp>>16), byte(timestamp>>8), byte(timestamp))
	}

	length := uint32(len(msg.Payload))
	header = append(header, byte(length>>16), byte(length>>8), byte(length))
	header = append(header, msg.TypeID)

	var sid [4]byte
	binary.LittleEndian.PutUint32(sid[:], msg.StreamID)
	header = append(header, sid[:]...)

	if extended {
		var ext [4]byte
		binary.BigEndian.PutUint32(ext[:], timestamp)
		header = append(header, ext[:]...)
	}

	if _, err := cw.w.Write(header); err != nil {
		return err
	}

	for offset := uint32(0); offset < length; {
		n := length - offset
		if n > cw.chunkSize {
			n = cw.chunkSize
		}
		if offset > 0 {
			// Format 3 continuation.
			if err := cw.w.WriteByte(byte(3<<6 | csid)); err != nil {
				return err
			}
			if extended {
				var ext [4]byte
				binary.BigEndian.PutUint32(ext[:], timestamp)
				if _, err := cw.w.Write(ext[:]); err != nil {
					return err
				}
			}
		}
		if _, err := cw.w.Write(msg.Payload[offset : offset+n]); err != nil {
			return err
		}
		offset += n
	}

	return cw.w.Flush()
}

func (cw *ChunkWriter) sendControl(typeID uint8, payload []byte) error {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	return cw.writeMessageLocked(csidControl, Message{TypeID: typeID, StreamID: 0, Payload: payload})
}

// SendWindowAckSize tells the peer how many bytes we will receive before
// acknowledging. Sent during connect; omitting it leaves the peer's
// window at its own default and makes stalls harder to reason about.
func (cw *ChunkWriter) SendWindowAckSize(size uint32) error {
	return cw.sendControl(MsgWindowAckSize, be32(size))
}

// SendSetPeerBandwidth asks the peer to cap its output. limitType 2 is
// "dynamic", which is what every server sends in practice.
func (cw *ChunkWriter) SendSetPeerBandwidth(size uint32, limitType byte) error {
	return cw.sendControl(MsgSetPeerBandwidth, append(be32(size), limitType))
}

func (cw *ChunkWriter) SendSetChunkSize(size uint32) error {
	if err := cw.sendControl(MsgSetChunkSize, be32(size)); err != nil {
		return err
	}
	return cw.SetChunkSize(size)
}

// SendAck reports the total number of bytes received so far.
//
// This is the message whose absence makes a hand-rolled server stall
// after about ninety seconds: the peer stops sending once its
// unacknowledged window fills, and neither side reports an error.
func (cw *ChunkWriter) SendAck(sequenceNumber uint32) error {
	return cw.sendControl(MsgAck, be32(sequenceNumber))
}

// SendStreamBegin tells the peer a stream is live. Publishers expect it
// before the onStatus that confirms their publish.
func (cw *ChunkWriter) SendStreamBegin(streamID uint32) error {
	payload := make([]byte, 6)
	binary.BigEndian.PutUint16(payload[0:2], userControlStreamBegin)
	binary.BigEndian.PutUint32(payload[2:6], streamID)
	return cw.sendControl(MsgUserControl, payload)
}

// AckWindow decides when an acknowledgement is due.
type AckWindow struct {
	size    uint32
	lastAck uint32
}

func NewAckWindow(size uint32) *AckWindow {
	return &AckWindow{size: size}
}

// Due reports whether an acknowledgement should be sent for the given
// running byte count, and records that it was.
//
// The subtraction is deliberately unsigned and wrapping: bytesRead is a
// uint32 that a long broadcast will overflow, and a signed comparison
// would stop acknowledging for four gigabytes after the wrap — a stall
// that would only appear on streams long enough to be painful to debug.
func (w *AckWindow) Due(bytesRead uint32) bool {
	if w.size == 0 {
		return false
	}
	if bytesRead-w.lastAck >= w.size {
		w.lastAck = bytesRead
		return true
	}
	return false
}

func be32(v uint32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, v)
	return b
}
```

Note the test file defines its own `be32`; since the test package is `rtmp_test`, the two do not collide.

- [ ] **Step 4: Run it to verify it passes**

Run: `go test ./services/edge/ingest/internal/rtmp/... -race -count=1 -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add services/edge/ingest/internal/rtmp
git commit -m "feat(ingest): chunk writer, protocol control messages and the ack window"
```

---

### Task 14: The publish session state machine

**Files:**

- Create: `services/edge/ingest/internal/session/session.go`
- Test: `services/edge/ingest/internal/session/session_test.go`

**Interfaces:**

- Consumes: nothing.
- Produces:
  - `type State int` with `StateHandshaking`, `StateConnected`, `StatePublishing`, `StateDraining`, `StateClosed`, and `String()`
  - `type EndReason string` with `EndPublisherDisconnected`, `EndIdleTimeout`, `EndReadTimeout`, `EndDownstreamFailure`, `EndServerShutdown`
  - `func New(remoteAddr string) *Session`
  - `(*Session).State() State`, `.Transition(to State) error`, `.End(reason EndReason) (EndReason, bool)`
  - exported fields `ID, ChannelID, ChannelSlug, StreamName string`, `RemoteAddr string`, `StartedAt time.Time`

- [ ] **Step 1: Write the failing test**

Create `services/edge/ingest/internal/session/session_test.go`:

```go
package session_test

import (
	"sync"
	"testing"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
)

func TestLegalTransitions(t *testing.T) {
	s := session.New("10.0.0.1:5000")

	if s.State() != session.StateHandshaking {
		t.Fatalf("initial state = %s, want handshaking", s.State())
	}
	for _, to := range []session.State{
		session.StateConnected,
		session.StatePublishing,
		session.StateDraining,
		session.StateClosed,
	} {
		if err := s.Transition(to); err != nil {
			t.Fatalf("Transition(%s): %v", to, err)
		}
	}
}

func TestIllegalTransitions(t *testing.T) {
	tests := []struct {
		name string
		path []session.State
		bad  session.State
	}{
		{"cannot publish before connecting", nil, session.StatePublishing},
		{"cannot reopen a closed session", []session.State{session.StateClosed}, session.StateConnected},
		{"cannot go back to handshaking", []session.State{session.StateConnected}, session.StateHandshaking},
		{"cannot un-drain", []session.State{session.StateConnected, session.StateDraining}, session.StatePublishing},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := session.New("10.0.0.1:5000")
			for _, to := range tt.path {
				if err := s.Transition(to); err != nil {
					t.Fatalf("setup Transition(%s): %v", to, err)
				}
			}
			if err := s.Transition(tt.bad); err == nil {
				t.Fatalf("Transition(%s) from %s = nil, want an error", tt.bad, s.State())
			}
		})
	}
}

func TestEndIsIdempotentAndKeepsTheFirstReason(t *testing.T) {
	s := session.New("10.0.0.1:5000")

	reason, first := s.End(session.EndReadTimeout)
	if !first {
		t.Fatal("first End reported first = false")
	}
	if reason != session.EndReadTimeout {
		t.Fatalf("reason = %s, want %s", reason, session.EndReadTimeout)
	}

	// The shutdown path also calls End. The read timeout is the true
	// cause and must survive.
	reason, first = s.End(session.EndServerShutdown)
	if first {
		t.Error("second End reported first = true")
	}
	if reason != session.EndReadTimeout {
		t.Errorf("reason = %s, want the original %s", reason, session.EndReadTimeout)
	}

	if s.State() != session.StateClosed {
		t.Errorf("state after End = %s, want closed", s.State())
	}
}

func TestEndIsRaceFree(t *testing.T) {
	// The read loop and the shutdown sequence race here in production.
	// Run with -race; exactly one caller must win.
	s := session.New("10.0.0.1:5000")

	const goroutines = 16
	var wg sync.WaitGroup
	firsts := make([]bool, goroutines)

	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func(i int) {
			defer wg.Done()
			_, first := s.End(session.EndPublisherDisconnected)
			firsts[i] = first
		}(i)
	}
	wg.Wait()

	count := 0
	for _, f := range firsts {
		if f {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("%d goroutines reported first = true, want exactly 1", count)
	}
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `go test ./services/edge/ingest/internal/session/...`
Expected: FAIL — package does not exist.

- [ ] **Step 3: Implement the session**

Create `services/edge/ingest/internal/session/session.go`:

```go
// Package session tracks one publisher's lifecycle.
//
// The state machine is small on purpose: its value is that illegal
// transitions are refused loudly rather than producing a session that is
// publishing but never connected.
package session

import (
	"fmt"
	"sync"
	"time"
)

type State int

const (
	StateHandshaking State = iota
	StateConnected
	StatePublishing
	StateDraining
	StateClosed
)

func (s State) String() string {
	switch s {
	case StateHandshaking:
		return "handshaking"
	case StateConnected:
		return "connected"
	case StatePublishing:
		return "publishing"
	case StateDraining:
		return "draining"
	case StateClosed:
		return "closed"
	default:
		return fmt.Sprintf("state(%d)", int(s))
	}
}

// EndReason mirrors dougtv.stream.v1.EndReason and control's
// stream_session.end_reason union.
type EndReason string

const (
	EndPublisherDisconnected EndReason = "publisher_disconnected"
	EndIdleTimeout           EndReason = "idle_timeout"
	EndReadTimeout           EndReason = "read_timeout"
	EndDownstreamFailure     EndReason = "downstream_failure"
	EndServerShutdown        EndReason = "server_shutdown"
)

// legal lists the states reachable from each state.
var legal = map[State][]State{
	StateHandshaking: {StateConnected, StateClosed},
	StateConnected:   {StatePublishing, StateDraining, StateClosed},
	StatePublishing:  {StateDraining, StateClosed},
	StateDraining:    {StateClosed},
	StateClosed:      {},
}

// Session is one publisher connection. Every field below the mutex is
// guarded; the exported fields above it are written once during the
// connect/publish handshake, before any other goroutine observes them.
type Session struct {
	// ID is control's session id. Empty until StartSession succeeds —
	// which it may never do, since session bookkeeping fails open.
	ID          string
	ChannelID   string
	ChannelSlug string
	StreamName  string
	RemoteAddr  string
	StartedAt   time.Time

	mu        sync.Mutex
	state     State
	endReason EndReason
	ended     bool
}

func New(remoteAddr string) *Session {
	return &Session{
		RemoteAddr: remoteAddr,
		StartedAt:  time.Now(),
		state:      StateHandshaking,
	}
}

func (s *Session) State() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

func (s *Session) Transition(to State) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, allowed := range legal[s.state] {
		if allowed == to {
			s.state = to
			return nil
		}
	}
	return fmt.Errorf("session: illegal transition %s -> %s", s.state, to)
}

// End closes the session, recording why.
//
// It returns the reason that was actually recorded and whether this call
// is the one that ended the session. Both the read loop and the shutdown
// sequence call this, and the first reason is the true one: a later
// server_shutdown must not overwrite the read_timeout that really ended
// the stream. The bool is what lets exactly one caller own the
// EndSession RPC and the metrics decrement.
func (s *Session) End(reason EndReason) (EndReason, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.ended {
		return s.endReason, false
	}
	s.ended = true
	s.endReason = reason
	s.state = StateClosed
	return reason, true
}
```

- [ ] **Step 4: Run it to verify it passes**

Run: `go test ./services/edge/ingest/internal/session/... -race -count=1 -v`
Expected: PASS — 4 tests, no race reports.

- [ ] **Step 5: Commit**

```bash
git add services/edge/ingest/internal/session
git commit -m "feat(ingest): publish session state machine with idempotent close"
```

---

### Task 15: Metrics, and the fail-closed `control` client

**Files:**

- Create: `services/edge/ingest/internal/metrics/metrics.go`
- Create: `services/edge/ingest/internal/auth/breaker.go`
- Create: `services/edge/ingest/internal/auth/auth.go`
- Test: `services/edge/ingest/internal/auth/breaker_test.go`
- Test: `services/edge/ingest/internal/auth/auth_test.go`

**Interfaces:**

- Consumes: `streamv1` (Task 5), `session.EndReason` (Task 14).
- Produces:
  - `metrics.Init() error`, and instruments `metrics.SessionsActive`, `metrics.PublishRejected`, `metrics.FramesDropped`, `metrics.ControlCallDuration`
  - `metrics.RecordRejection(ctx context.Context, reason string)`
  - `auth.Breaker` with `NewBreaker(threshold int, cooldown time.Duration) *Breaker`, `Allow() bool`, `Success()`, `Failure()`, and settable `Now func() time.Time`
  - `auth.Client` with `New(cc grpc.ClientConnInterface, timeout, sessionTimeout time.Duration, br *Breaker) *Client`
  - `(*Client).ValidateStreamKey(ctx context.Context, key string) (Channel, error)`
  - `(*Client).StartSession(ctx context.Context, channelID, node string) (string, error)`
  - `(*Client).EndSession(ctx context.Context, sessionID string, reason session.EndReason) error`
  - `type Channel struct { ID, Slug string }`
  - sentinel errors `ErrInvalidKey`, `ErrUnavailable`, `ErrBreakerOpen`

- [ ] **Step 1: Write the metrics package**

Create `services/edge/ingest/internal/metrics/metrics.go`:

```go
// Package metrics owns ingest's OpenTelemetry instruments.
//
// Instrument names carry no _total suffix: the Prometheus exporter in
// the collector appends it to counters. Naming the instrument
// ingest_publish_rejected_total would surface as
// ingest_publish_rejected_total_total in Grafana.
package metrics

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var (
	// SessionsActive is the number of publishers currently connected.
	SessionsActive metric.Int64UpDownCounter

	// PublishRejected counts refused publish attempts, by reason.
	PublishRejected metric.Int64Counter

	// FramesDropped counts frames the bounded pipeline discarded.
	FramesDropped metric.Int64Counter

	// ControlCallDuration measures the ingest -> control hop, by method
	// and outcome, so the 200ms budget can be checked against reality
	// rather than assumed.
	ControlCallDuration metric.Float64Histogram
)

// Rejection reasons. Kept as constants so the label set stays bounded —
// a free-form reason string would blow up cardinality.
const (
	ReasonInvalidKey         = "invalid_key"
	ReasonControlUnavailable = "control_unavailable"
	ReasonBreakerOpen        = "breaker_open"
	ReasonBadPublishCommand  = "bad_publish_command"
	ReasonDraining           = "draining"
)

func Init() error {
	meter := otel.Meter("ingest")

	var err error
	if SessionsActive, err = meter.Int64UpDownCounter(
		"rtmp_sessions_active",
		metric.WithDescription("RTMP publishers currently connected"),
	); err != nil {
		return err
	}
	if PublishRejected, err = meter.Int64Counter(
		"ingest_publish_rejected",
		metric.WithDescription("Publish attempts refused, by reason"),
	); err != nil {
		return err
	}
	if FramesDropped, err = meter.Int64Counter(
		"ingest_frames_dropped",
		metric.WithDescription("Frames discarded because the pipeline buffer was full"),
	); err != nil {
		return err
	}
	if ControlCallDuration, err = meter.Float64Histogram(
		"ingest_control_call_duration_seconds",
		metric.WithDescription("Duration of synchronous calls to control"),
		metric.WithUnit("s"),
	); err != nil {
		return err
	}
	return nil
}

// RecordRejection is a convenience wrapper so callers do not each
// construct the attribute set.
func RecordRejection(ctx context.Context, reason string) {
	if PublishRejected == nil {
		return // Init not called: tests, mostly
	}
	PublishRejected.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}
```

- [ ] **Step 2: Write the failing breaker test**

Create `services/edge/ingest/internal/auth/breaker_test.go`:

```go
package auth_test

import (
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/auth"
)

func TestBreakerOpensAfterThreshold(t *testing.T) {
	b := auth.NewBreaker(3, time.Minute)

	for i := 0; i < 2; i++ {
		b.Failure()
		if !b.Allow() {
			t.Fatalf("breaker opened after %d failures, threshold is 3", i+1)
		}
	}

	b.Failure()
	if b.Allow() {
		t.Fatal("breaker still closed after 3 failures")
	}
}

func TestBreakerResetsOnSuccess(t *testing.T) {
	b := auth.NewBreaker(3, time.Minute)
	b.Failure()
	b.Failure()
	b.Success()
	b.Failure()
	b.Failure()

	if !b.Allow() {
		t.Fatal("a success did not reset the failure count")
	}
}

func TestBreakerHalfOpensAfterCooldown(t *testing.T) {
	now := time.Now()
	b := auth.NewBreaker(1, 30*time.Second)
	b.Now = func() time.Time { return now }

	b.Failure()
	if b.Allow() {
		t.Fatal("breaker should be open")
	}

	now = now.Add(29 * time.Second)
	if b.Allow() {
		t.Fatal("breaker opened early")
	}

	now = now.Add(2 * time.Second)
	if !b.Allow() {
		t.Fatal("breaker did not half-open after the cooldown")
	}

	// Only one probe per cooldown: the half-open call re-arms the timer,
	// so a flood of publishers does not all get through at once.
	if b.Allow() {
		t.Fatal("breaker allowed a second probe in the same cooldown")
	}
}
```

- [ ] **Step 3: Run it to verify it fails, then implement the breaker**

Run: `go test ./services/edge/ingest/internal/auth/...`
Expected: FAIL — package does not exist.

Create `services/edge/ingest/internal/auth/breaker.go`:

```go
package auth

import (
	"sync"
	"time"
)

// Breaker is a minimal consecutive-failure circuit breaker.
//
// Its purpose here is not resilience in the usual sense — validation
// fails closed either way, so an open breaker rejects exactly the
// publishers a timeout would have rejected. What it buys is *speed of
// rejection*: with control down, every publish otherwise waits the full
// 200ms before being refused, and a reconnecting encoder retries in a
// tight loop. Open the circuit and the refusal is immediate.
type Breaker struct {
	// Now is injectable so tests do not sleep.
	Now func() time.Time

	threshold int
	cooldown  time.Duration

	mu       sync.Mutex
	failures int
	open     bool
	openedAt time.Time
}

func NewBreaker(threshold int, cooldown time.Duration) *Breaker {
	return &Breaker{
		Now:       time.Now,
		threshold: threshold,
		cooldown:  cooldown,
	}
}

// Allow reports whether a call may proceed. When the breaker is open and
// the cooldown has elapsed it allows exactly one probe and re-arms, so a
// crowd of reconnecting encoders does not all stampede a recovering
// control at once.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.open {
		return true
	}
	if b.Now().Sub(b.openedAt) < b.cooldown {
		return false
	}
	b.openedAt = b.Now()
	return true
}

func (b *Breaker) Success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures = 0
	b.open = false
}

func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures++
	if b.failures >= b.threshold {
		b.open = true
		b.openedAt = b.Now()
	}
}
```

Run: `go test ./services/edge/ingest/internal/auth/... -race -count=1`
Expected: PASS — 3 breaker tests.

- [ ] **Step 4: Write the failing auth client test**

Create `services/edge/ingest/internal/auth/auth_test.go`:

```go
package auth_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	streamv1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/stream/v1"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/auth"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
)

// fakeService implements streamv1.StreamServiceClient. The generated
// interface is what makes this possible without a network.
type fakeService struct {
	streamv1.StreamServiceClient

	validate func(context.Context, *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error)
	start    func(context.Context, *streamv1.StartSessionRequest) (*streamv1.StartSessionResponse, error)
	end      func(context.Context, *streamv1.EndSessionRequest) (*streamv1.EndSessionResponse, error)
}

func (f *fakeService) ValidateStreamKey(ctx context.Context, in *streamv1.ValidateStreamKeyRequest, _ ...grpc.CallOption) (*streamv1.ValidateStreamKeyResponse, error) {
	return f.validate(ctx, in)
}

func (f *fakeService) StartSession(ctx context.Context, in *streamv1.StartSessionRequest, _ ...grpc.CallOption) (*streamv1.StartSessionResponse, error) {
	return f.start(ctx, in)
}

func (f *fakeService) EndSession(ctx context.Context, in *streamv1.EndSessionRequest, _ ...grpc.CallOption) (*streamv1.EndSessionResponse, error) {
	return f.end(ctx, in)
}

func clientWith(f *fakeService) *auth.Client {
	return auth.NewWithService(f, 200*time.Millisecond, 500*time.Millisecond, auth.NewBreaker(3, time.Minute))
}

func TestValidateStreamKeyAccepts(t *testing.T) {
	c := clientWith(&fakeService{
		validate: func(_ context.Context, in *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error) {
			if in.GetStreamKey() != "dtv_good" {
				t.Errorf("stream key = %q", in.GetStreamKey())
			}
			return &streamv1.ValidateStreamKeyResponse{
				Valid: true, ChannelId: "chan-1", ChannelSlug: "douglas",
			}, nil
		},
	})

	ch, err := c.ValidateStreamKey(context.Background(), "dtv_good")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ch.ID != "chan-1" || ch.Slug != "douglas" {
		t.Fatalf("channel = %+v", ch)
	}
}

func TestValidateStreamKeyRejects(t *testing.T) {
	c := clientWith(&fakeService{
		validate: func(context.Context, *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error) {
			return &streamv1.ValidateStreamKeyResponse{Valid: false}, nil
		},
	})

	if _, err := c.ValidateStreamKey(context.Background(), "dtv_bad"); !errors.Is(err, auth.ErrInvalidKey) {
		t.Fatalf("error = %v, want ErrInvalidKey", err)
	}
}

// The failure direction that matters: control being unreachable must
// reject the stream, never admit it.
func TestValidateStreamKeyFailsClosed(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
	}{
		{"unavailable", status.Error(codes.Unavailable, "connection refused")},
		{"internal", status.Error(codes.Internal, "boom")},
		{"deadline", status.Error(codes.DeadlineExceeded, "too slow")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := clientWith(&fakeService{
				validate: func(context.Context, *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error) {
					return nil, tt.err
				},
			})

			_, err := c.ValidateStreamKey(context.Background(), "dtv_any")
			if err == nil {
				t.Fatal("control failure admitted the stream — this must fail closed")
			}
			if !errors.Is(err, auth.ErrUnavailable) {
				t.Fatalf("error = %v, want ErrUnavailable", err)
			}
		})
	}
}

func TestValidateStreamKeyAppliesItsBudget(t *testing.T) {
	c := clientWith(&fakeService{
		validate: func(ctx context.Context, _ *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error) {
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Fatal("no deadline on the outgoing context — the dependency is unbounded")
			}
			if remaining := time.Until(deadline); remaining > 250*time.Millisecond {
				t.Fatalf("deadline is %s away, want about 200ms", remaining)
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	})

	started := time.Now()
	_, err := c.ValidateStreamKey(context.Background(), "dtv_slow")
	elapsed := time.Since(started)

	if !errors.Is(err, auth.ErrUnavailable) {
		t.Fatalf("error = %v, want ErrUnavailable", err)
	}
	if elapsed > time.Second {
		t.Fatalf("took %s — the timeout is not being enforced", elapsed)
	}
}

func TestBreakerShortCircuitsAfterRepeatedFailure(t *testing.T) {
	calls := 0
	c := clientWith(&fakeService{
		validate: func(context.Context, *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error) {
			calls++
			return nil, status.Error(codes.Unavailable, "down")
		},
	})

	for i := 0; i < 3; i++ {
		if _, err := c.ValidateStreamKey(context.Background(), "dtv_any"); err == nil {
			t.Fatal("expected failure")
		}
	}

	_, err := c.ValidateStreamKey(context.Background(), "dtv_any")
	if !errors.Is(err, auth.ErrBreakerOpen) {
		t.Fatalf("error = %v, want ErrBreakerOpen", err)
	}
	if calls != 3 {
		t.Errorf("made %d RPCs, want 3 — the fourth should not have left the process", calls)
	}
}

// Session bookkeeping fails open: a control outage must not kill a live
// broadcast.
func TestSessionCallsFailOpen(t *testing.T) {
	c := clientWith(&fakeService{
		start: func(context.Context, *streamv1.StartSessionRequest) (*streamv1.StartSessionResponse, error) {
			return nil, status.Error(codes.Unavailable, "down")
		},
		end: func(context.Context, *streamv1.EndSessionRequest) (*streamv1.EndSessionResponse, error) {
			return nil, status.Error(codes.Unavailable, "down")
		},
	})

	id, err := c.StartSession(context.Background(), "chan-1", "ingest-0")
	if err == nil {
		t.Fatal("expected an error to be reported")
	}
	if id != "" {
		t.Errorf("session id = %q, want empty", id)
	}
	// The caller decides to continue; the client's job is to report, not
	// to decide. What it must NOT do is trip the validation breaker.
	if _, err := c.ValidateStreamKey(context.Background(), "x"); errors.Is(err, auth.ErrBreakerOpen) {
		t.Error("session failures tripped the validation breaker")
	}

	if err := c.EndSession(context.Background(), "sess-1", session.EndServerShutdown); err == nil {
		t.Error("expected EndSession to report the failure")
	}
}

func TestEndSessionMapsReasons(t *testing.T) {
	var got streamv1.EndReason
	c := clientWith(&fakeService{
		end: func(_ context.Context, in *streamv1.EndSessionRequest) (*streamv1.EndSessionResponse, error) {
			got = in.GetReason()
			return &streamv1.EndSessionResponse{}, nil
		},
	})

	if err := c.EndSession(context.Background(), "sess-1", session.EndReadTimeout); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != streamv1.EndReason_END_REASON_READ_TIMEOUT {
		t.Fatalf("reason = %v, want END_REASON_READ_TIMEOUT", got)
	}
}
```

- [ ] **Step 5: Run it to verify it fails**

Run: `go test ./services/edge/ingest/internal/auth/...`
Expected: FAIL — `undefined: auth.NewWithService`.

- [ ] **Step 6: Implement the client**

Create `services/edge/ingest/internal/auth/auth.go`:

```go
// Package auth is ingest's client for control's StreamService.
//
// Two failure directions live here, and they are deliberately different:
//
//   - ValidateStreamKey fails CLOSED. A stream that cannot be
//     authorised is not accepted, whatever the reason.
//   - StartSession and EndSession fail OPEN. Losing a session row is a
//     bookkeeping problem; ending a live broadcast to fix bookkeeping is
//     the wrong trade. This package reports the error and lets the
//     caller carry on.
package auth

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"

	streamv1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/stream/v1"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/metrics"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
)

var (
	// ErrInvalidKey means control answered, and the answer was no.
	ErrInvalidKey = errors.New("auth: stream key rejected")

	// ErrUnavailable means control did not answer. Treated identically
	// to a rejection at the call site — that is what fail closed means.
	ErrUnavailable = errors.New("auth: control unavailable")

	// ErrBreakerOpen means we did not even try.
	ErrBreakerOpen = errors.New("auth: control circuit breaker open")
)

// Channel is the subset of a channel that ingest needs.
type Channel struct {
	ID   string
	Slug string
}

type Client struct {
	svc            streamv1.StreamServiceClient
	timeout        time.Duration
	sessionTimeout time.Duration
	breaker        *Breaker
}

func New(cc grpc.ClientConnInterface, timeout, sessionTimeout time.Duration, br *Breaker) *Client {
	return NewWithService(streamv1.NewStreamServiceClient(cc), timeout, sessionTimeout, br)
}

// NewWithService is the seam tests use to supply a fake.
func NewWithService(svc streamv1.StreamServiceClient, timeout, sessionTimeout time.Duration, br *Breaker) *Client {
	return &Client{svc: svc, timeout: timeout, sessionTimeout: sessionTimeout, breaker: br}
}

// ValidateStreamKey resolves a key to its channel.
//
// Every error path returns an error, and the caller rejects the publish
// on any of them. There is no branch here that admits a stream when
// control is unhappy or unreachable.
func (c *Client) ValidateStreamKey(ctx context.Context, key string) (Channel, error) {
	if !c.breaker.Allow() {
		return Channel{}, ErrBreakerOpen
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	started := time.Now()
	res, err := c.svc.ValidateStreamKey(ctx, &streamv1.ValidateStreamKeyRequest{StreamKey: key})
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	c.record(ctx, "ValidateStreamKey", outcome, started)

	if err != nil {
		// Only transport-level failures move the breaker. A wrong key is
		// control working correctly.
		c.breaker.Failure()
		return Channel{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	c.breaker.Success()

	if !res.GetValid() {
		return Channel{}, ErrInvalidKey
	}
	return Channel{ID: res.GetChannelId(), Slug: res.GetChannelSlug()}, nil
}

// StartSession opens a session row. Fails open: on error the caller logs
// and keeps the stream, leaving Session.ID empty.
func (c *Client) StartSession(ctx context.Context, channelID, node string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, c.sessionTimeout)
	defer cancel()

	started := time.Now()
	res, err := c.svc.StartSession(ctx, &streamv1.StartSessionRequest{
		ChannelId:  channelID,
		IngestNode: node,
	})
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	c.record(ctx, "StartSession", outcome, started)

	if err != nil {
		// Deliberately not c.breaker.Failure(): the breaker exists to
		// speed up publish rejection, and bookkeeping trouble must not
		// start refusing valid streams.
		return "", fmt.Errorf("auth: start session: %w", err)
	}
	return res.GetSessionId(), nil
}

// EndSession closes a session row. Best effort by design.
func (c *Client) EndSession(ctx context.Context, sessionID string, reason session.EndReason) error {
	ctx, cancel := context.WithTimeout(ctx, c.sessionTimeout)
	defer cancel()

	started := time.Now()
	_, err := c.svc.EndSession(ctx, &streamv1.EndSessionRequest{
		SessionId: sessionID,
		Reason:    protoReason(reason),
	})
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	c.record(ctx, "EndSession", outcome, started)

	if err != nil {
		return fmt.Errorf("auth: end session: %w", err)
	}
	return nil
}

func (c *Client) record(ctx context.Context, method, outcome string, started time.Time) {
	if metrics.ControlCallDuration == nil {
		return
	}
	metrics.ControlCallDuration.Record(ctx, time.Since(started).Seconds(),
		metric.WithAttributes(
			attribute.String("method", method),
			attribute.String("outcome", outcome),
		))
}

func protoReason(r session.EndReason) streamv1.EndReason {
	switch r {
	case session.EndPublisherDisconnected:
		return streamv1.EndReason_END_REASON_PUBLISHER_DISCONNECTED
	case session.EndIdleTimeout:
		return streamv1.EndReason_END_REASON_IDLE_TIMEOUT
	case session.EndReadTimeout:
		return streamv1.EndReason_END_REASON_READ_TIMEOUT
	case session.EndDownstreamFailure:
		return streamv1.EndReason_END_REASON_DOWNSTREAM_FAILURE
	case session.EndServerShutdown:
		return streamv1.EndReason_END_REASON_SERVER_SHUTDOWN
	default:
		return streamv1.EndReason_END_REASON_UNSPECIFIED
	}
}
```

- [ ] **Step 7: Run it to verify it passes**

Run: `go test ./services/edge/ingest/internal/auth/... -race -count=1 -v`
Expected: PASS — 3 breaker tests and 7 client tests.

- [ ] **Step 8: Commit**

```bash
git add services/edge/ingest/internal/metrics services/edge/ingest/internal/auth
git commit -m "feat(ingest): fail-closed control client with a circuit breaker and metrics"
```

---

### Task 16: The bounded pipeline

**Files:**

- Create: `services/edge/ingest/internal/pipeline/sink.go`
- Create: `services/edge/ingest/internal/pipeline/pipeline.go`
- Test: `services/edge/ingest/internal/pipeline/pipeline_test.go`

**Interfaces:**

- Consumes: `metrics` (Task 15).
- Produces:
  - `type FrameKind uint8` with `KindAudio`, `KindVideo`, `KindMetadata`
  - `type Frame struct { Kind FrameKind; Timestamp uint32; Keyframe bool; Payload []byte }`
  - `type Sink interface { Write(context.Context, Frame) error; Close(context.Context) error }`
  - `type DiscardSink struct{}` implementing `Sink`
  - `func IsKeyframe(flvVideoPayload []byte) bool`
  - `func New(sink Sink, capacity int, log *slog.Logger) *Pipeline`
  - `(*Pipeline).Start(ctx context.Context)`, `.Submit(f Frame)`, `.Close(ctx context.Context) error`, `.Dropped() int64`, `.Err() error`

**This task carries the 1a exit criterion.** "The drop counter is observable under a deliberately stalled consumer" is `TestSubmitNeverBlocks` plus `TestDropsAreCounted` below.

- [ ] **Step 1: Write the sink**

Create `services/edge/ingest/internal/pipeline/sink.go`:

```go
package pipeline

import "context"

// Sink is whatever consumes decoded frames.
//
// Phase 1a ships DiscardSink; Phase 1b substitutes the gRPC client that
// streams to transcoder. The interface exists now so the bounded buffer
// and its drop policy — which is the interesting part — can be built and
// measured before a transcoder exists.
type Sink interface {
	// Write consumes one frame. It may block; the pipeline's whole job
	// is to make sure that blocking never reaches the RTMP read loop.
	Write(ctx context.Context, f Frame) error

	Close(ctx context.Context) error
}

// DiscardSink throws frames away.
type DiscardSink struct{}

func (DiscardSink) Write(context.Context, Frame) error { return nil }
func (DiscardSink) Close(context.Context) error        { return nil }
```

- [ ] **Step 2: Write the failing test**

Create `services/edge/ingest/internal/pipeline/pipeline_test.go`:

```go
package pipeline_test

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// stalledSink blocks every write until released.
type stalledSink struct {
	release chan struct{}
	mu      sync.Mutex
	written int
}

func newStalledSink() *stalledSink {
	return &stalledSink{release: make(chan struct{})}
}

func (s *stalledSink) Write(ctx context.Context, _ pipeline.Frame) error {
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	s.mu.Lock()
	s.written++
	s.mu.Unlock()
	return nil
}

func (s *stalledSink) Close(context.Context) error { return nil }

type recordingSink struct {
	mu     sync.Mutex
	frames []pipeline.Frame
}

func (s *recordingSink) Write(_ context.Context, f pipeline.Frame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frames = append(s.frames, f)
	return nil
}

func (s *recordingSink) Close(context.Context) error { return nil }

func (s *recordingSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.frames)
}

func audio(ts uint32) pipeline.Frame {
	return pipeline.Frame{Kind: pipeline.KindAudio, Timestamp: ts, Payload: []byte{0xAF, 0x01}}
}

func keyframe(ts uint32) pipeline.Frame {
	return pipeline.Frame{Kind: pipeline.KindVideo, Timestamp: ts, Keyframe: true, Payload: []byte{0x17, 0x01}}
}

func interframe(ts uint32) pipeline.Frame {
	return pipeline.Frame{Kind: pipeline.KindVideo, Timestamp: ts, Payload: []byte{0x27, 0x01}}
}

// The exit criterion for Phase 1a: a stalled consumer must never reach
// back and block the RTMP read loop. Blocking it would stall the TCP
// receive window and corrupt the publisher's timing — turning a
// downstream problem into an upstream encoding problem.
func TestSubmitNeverBlocks(t *testing.T) {
	sink := newStalledSink()
	p := pipeline.New(sink, 4, quietLogger())
	p.Start(context.Background())
	defer func() {
		close(sink.release)
		_ = p.Close(context.Background())
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 10_000; i++ {
			p.Submit(audio(uint32(i)))
		}
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Submit blocked against a stalled sink")
	}

	if p.Dropped() == 0 {
		t.Fatal("Dropped() = 0 — frames vanished without being counted")
	}
}

func TestDropsAreCounted(t *testing.T) {
	sink := newStalledSink()
	p := pipeline.New(sink, 2, quietLogger())
	p.Start(context.Background())
	defer func() {
		close(sink.release)
		_ = p.Close(context.Background())
	}()

	const submitted = 100
	for i := 0; i < submitted; i++ {
		p.Submit(audio(uint32(i)))
	}

	dropped := p.Dropped()
	// Capacity 2 plus at most one in flight in the consumer.
	if dropped < submitted-3 {
		t.Fatalf("Dropped() = %d, want at least %d", dropped, submitted-3)
	}
}

func TestResumesOnlyAtAKeyframe(t *testing.T) {
	sink := newStalledSink()
	p := pipeline.New(sink, 1, quietLogger())
	p.Start(context.Background())

	// Fill the buffer and force the pipeline into dropping.
	for i := 0; i < 50; i++ {
		p.Submit(interframe(uint32(i)))
	}
	if p.Dropped() == 0 {
		t.Fatal("expected to be dropping")
	}

	// Drain, so there is room again.
	close(sink.release)
	time.Sleep(50 * time.Millisecond)

	// An inter-frame must still be dropped: resuming mid-GOP would emit
	// frames the decoder cannot use.
	before := p.Dropped()
	p.Submit(interframe(999))
	if p.Dropped() != before+1 {
		t.Error("resumed on an inter-frame; must wait for a keyframe")
	}

	p.Submit(keyframe(1000))
	time.Sleep(50 * time.Millisecond)
	p.Submit(audio(1001))
	time.Sleep(50 * time.Millisecond)

	if p.Dropped() != before+1 {
		t.Errorf("still dropping after a keyframe: %d", p.Dropped())
	}

	_ = p.Close(context.Background())
}

func TestDeliversInOrderWhenKeepingUp(t *testing.T) {
	sink := &recordingSink{}
	p := pipeline.New(sink, 64, quietLogger())
	p.Start(context.Background())

	for i := 0; i < 20; i++ {
		p.Submit(audio(uint32(i)))
	}
	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if sink.count() != 20 {
		t.Fatalf("sink received %d frames, want 20", sink.count())
	}
	for i, f := range sink.frames {
		if f.Timestamp != uint32(i) {
			t.Fatalf("frame %d has timestamp %d — order was not preserved", i, f.Timestamp)
		}
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	p := pipeline.New(pipeline.DiscardSink{}, 4, quietLogger())
	p.Start(context.Background())

	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestSubmitAfterCloseDoesNotPanic(t *testing.T) {
	p := pipeline.New(pipeline.DiscardSink{}, 4, quietLogger())
	p.Start(context.Background())
	_ = p.Close(context.Background())

	// The read loop can race the shutdown path. A send on a closed
	// channel would panic and take the process down.
	p.Submit(audio(1))
}

func TestIsKeyframe(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
		want    bool
	}{
		{"keyframe avc", []byte{0x17, 0x01, 0x00}, true},
		{"inter frame avc", []byte{0x27, 0x01, 0x00}, false},
		{"disposable inter frame", []byte{0x37, 0x01}, false},
		{"empty", nil, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := pipeline.IsKeyframe(tt.payload); got != tt.want {
				t.Errorf("IsKeyframe(% x) = %v, want %v", tt.payload, got, tt.want)
			}
		})
	}
}
```

- [ ] **Step 3: Run it to verify it fails**

Run: `go test ./services/edge/ingest/internal/pipeline/...`
Expected: FAIL — `undefined: pipeline.New`.

- [ ] **Step 4: Implement the pipeline**

Create `services/edge/ingest/internal/pipeline/pipeline.go`:

```go
// Package pipeline is the bounded buffer between the RTMP read loop and
// whatever consumes frames.
//
// The capacity and the drop policy are the point. An unbounded channel
// here would turn a slow consumer into an out-of-memory kill twenty
// minutes later, and would hide the backpressure decision that the whole
// service exists to make.
package pipeline

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/metrics"
)

type FrameKind uint8

const (
	KindAudio FrameKind = iota
	KindVideo
	KindMetadata
)

// Frame is one FLV tag body with the metadata the consumer needs.
type Frame struct {
	Kind      FrameKind
	Timestamp uint32
	Keyframe  bool
	Payload   []byte
}

// IsKeyframe reports whether an FLV video tag body is a keyframe. The
// high nibble of the first byte is the frame type; 1 is "key frame".
func IsKeyframe(flvVideoPayload []byte) bool {
	return len(flvVideoPayload) > 0 && flvVideoPayload[0]>>4 == 1
}

// Pipeline moves frames from the read loop to a Sink without ever
// blocking the read loop.
type Pipeline struct {
	frames chan Frame
	sink   Sink
	log    *slog.Logger

	// dropping and runLength are touched only by Submit, which one
	// goroutine — the connection's read loop — owns. No lock needed, and
	// adding one would be a lie about the concurrency model.
	dropping  bool
	runLength int64

	dropped atomic.Int64
	err     atomic.Pointer[error]

	closeOnce sync.Once
	closed    atomic.Bool
	done      chan struct{}
}

func New(sink Sink, capacity int, log *slog.Logger) *Pipeline {
	return &Pipeline{
		frames: make(chan Frame, capacity),
		sink:   sink,
		log:    log,
		done:   make(chan struct{}),
	}
}

// Start launches the consumer goroutine.
func (p *Pipeline) Start(ctx context.Context) {
	go func() {
		defer close(p.done)
		for f := range p.frames {
			if err := p.sink.Write(ctx, f); err != nil {
				p.err.Store(&err)
				p.log.Error("sink write failed, stopping pipeline", "error", err)
				// Drain the rest so Submit's non-blocking send keeps
				// succeeding and Close does not deadlock. The frames go
				// nowhere; the connection is about to end anyway.
				for range p.frames {
				}
				return
			}
		}
	}()
}

// Submit offers a frame. It never blocks.
//
// Policy when the buffer is full: drop frames until the next keyframe,
// then resume. Dropping to a GOP boundary keeps the output decodable —
// resuming mid-GOP would emit frames whose reference frames were thrown
// away.
func (p *Pipeline) Submit(f Frame) {
	if p.closed.Load() {
		return
	}

	if p.dropping {
		if !(f.Kind == KindVideo && f.Keyframe) {
			p.drop()
			return
		}
		select {
		case p.frames <- f:
			p.log.Warn("pipeline resumed at keyframe", "dropped_frames", p.runLength)
			p.dropping = false
			p.runLength = 0
		default:
			p.drop()
		}
		return
	}

	select {
	case p.frames <- f:
	default:
		p.dropping = true
		p.log.Warn("pipeline buffer full, dropping until the next keyframe",
			"capacity", cap(p.frames))
		p.drop()
	}
}

func (p *Pipeline) drop() {
	p.runLength++
	p.dropped.Add(1)
	if metrics.FramesDropped != nil {
		metrics.FramesDropped.Add(context.Background(), 1)
	}
}

// Dropped is the total number of frames discarded.
func (p *Pipeline) Dropped() int64 { return p.dropped.Load() }

// Err reports a sink failure, if one happened.
func (p *Pipeline) Err() error {
	if e := p.err.Load(); e != nil {
		return *e
	}
	return nil
}

// Close stops accepting frames, waits for the consumer to finish what is
// buffered, and closes the sink. Safe to call more than once, and safe
// to race with Submit.
func (p *Pipeline) Close(ctx context.Context) error {
	var err error
	p.closeOnce.Do(func() {
		// Set before closing the channel: Submit checks this flag, so a
		// racing Submit either sees closed and returns, or completes its
		// send before the close below.
		p.closed.Store(true)
		close(p.frames)
		<-p.done
		err = p.sink.Close(ctx)
	})
	return err
}
```

- [ ] **Step 5: Run it to verify it passes**

Run: `go test ./services/edge/ingest/internal/pipeline/... -race -count=1 -v`
Expected: PASS — 7 tests, no race reports.

- [ ] **Step 6: Confirm the exit-criterion test genuinely fails without the policy**

Temporarily change `Submit`'s final `select` to a plain blocking send (`p.frames <- f`), and re-run:

Run: `go test ./services/edge/ingest/internal/pipeline/ -run TestSubmitNeverBlocks -race`
Expected: FAIL with "Submit blocked against a stalled sink". **Revert the change.** A backpressure test nobody has watched fail is not evidence of backpressure.

- [ ] **Step 7: Commit**

```bash
git add services/edge/ingest/internal/pipeline
git commit -m "feat(ingest): bounded frame pipeline that drops to the next keyframe"
```

---

### Task 17: Command messages — connect, createStream, publish

**Files:**

- Create: `services/edge/ingest/internal/rtmp/command.go`
- Test: `services/edge/ingest/internal/rtmp/command_test.go`

**Interfaces:**

- Consumes: `amf` (Task 10), `ChunkWriter` (Task 13).
- Produces:
  - `type Command struct { Name string; TransactionID float64; Args []amf.Value }`
  - `func DecodeCommand(payload []byte) (Command, error)`
  - `func StreamKeyFromPublish(args []amf.Value) (string, error)`
  - `(*ChunkWriter).SendConnectSuccess(txID float64) error`
  - `(*ChunkWriter).SendCreateStreamSuccess(txID float64, streamID uint32) error`
  - `(*ChunkWriter).SendOnStatus(streamID uint32, level, code, description string) error`
  - `(*ChunkWriter).SendCommandError(txID float64, code, description string) error`

- [ ] **Step 1: Write the failing test**

Create `services/edge/ingest/internal/rtmp/command_test.go`:

```go
package rtmp_test

import (
	"bytes"
	"testing"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/amf"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/rtmp"
)

func encodeCommand(t *testing.T, values ...amf.Value) []byte {
	t.Helper()
	b, err := amf.Encode(nil, values...)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return b
}

func TestDecodeConnect(t *testing.T) {
	payload := encodeCommand(t,
		"connect",
		float64(1),
		amf.Object{
			{Key: "app", Value: "live"},
			{Key: "tcUrl", Value: "rtmp://localhost:1935/live"},
			{Key: "objectEncoding", Value: float64(0)},
		},
	)

	cmd, err := rtmp.DecodeCommand(payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cmd.Name != "connect" {
		t.Errorf("Name = %q, want connect", cmd.Name)
	}
	if cmd.TransactionID != 1 {
		t.Errorf("TransactionID = %v, want 1", cmd.TransactionID)
	}
	if len(cmd.Args) != 1 {
		t.Fatalf("got %d args, want 1", len(cmd.Args))
	}
	obj, ok := cmd.Args[0].(amf.Object)
	if !ok {
		t.Fatalf("arg is %T, want amf.Object", cmd.Args[0])
	}
	if obj.String("app") != "live" {
		t.Errorf("app = %q", obj.String("app"))
	}
}

func TestDecodeCommandRejectsGarbage(t *testing.T) {
	for _, tt := range []struct {
		name    string
		payload []byte
	}{
		{"empty", nil},
		{"no transaction id", encodeCommand(t, "connect")},
		{"name is not a string", encodeCommand(t, float64(3), float64(1))},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := rtmp.DecodeCommand(tt.payload); err == nil {
				t.Fatal("expected an error, got nil")
			}
		})
	}
}

func TestStreamKeyFromPublish(t *testing.T) {
	tests := []struct {
		name string
		args []amf.Value
		want string
	}{
		{
			name: "plain key",
			args: []amf.Value{nil, "dtv_abc123", "live"},
			want: "dtv_abc123",
		},
		{
			// OBS appends query parameters when the URL has them, and
			// ffmpeg passes through whatever the user typed.
			name: "key with query parameters",
			args: []amf.Value{nil, "dtv_abc123?token=x&y=2", "live"},
			want: "dtv_abc123",
		},
		{
			name: "no publish type argument",
			args: []amf.Value{nil, "dtv_abc123"},
			want: "dtv_abc123",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := rtmp.StreamKeyFromPublish(tt.args)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestStreamKeyFromPublishRejectsBadArgs(t *testing.T) {
	for _, tt := range []struct {
		name string
		args []amf.Value
	}{
		{"no arguments", nil},
		{"command object only", []amf.Value{nil}},
		{"empty name", []amf.Value{nil, ""}},
		{"only query parameters", []amf.Value{nil, "?token=x"}},
		{"name is not a string", []amf.Value{nil, float64(7)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := rtmp.StreamKeyFromPublish(tt.args); err == nil {
				t.Fatal("expected an error, got nil")
			}
		})
	}
}

func TestSendConnectSuccess(t *testing.T) {
	var buf bytes.Buffer
	w := rtmp.NewChunkWriter(&buf)

	if err := w.SendConnectSuccess(1); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg, err := rtmp.NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.TypeID != rtmp.MsgCommandAMF0 {
		t.Fatalf("TypeID = %d, want %d", msg.TypeID, rtmp.MsgCommandAMF0)
	}

	values, err := amf.Decode(msg.Payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if values[0] != "_result" {
		t.Errorf("name = %#v, want _result", values[0])
	}
	if values[1] != float64(1) {
		t.Errorf("transaction id = %#v, want 1", values[1])
	}

	info, ok := values[3].(amf.Object)
	if !ok {
		t.Fatalf("info is %T, want amf.Object", values[3])
	}
	if info.String("code") != "NetConnection.Connect.Success" {
		t.Errorf("code = %q", info.String("code"))
	}
	// Publishers check this before deciding which AMF version to speak.
	if v, _ := info.Get("objectEncoding"); v != float64(0) {
		t.Errorf("objectEncoding = %#v, want 0", v)
	}
}

func TestSendOnStatusPublishStart(t *testing.T) {
	var buf bytes.Buffer
	w := rtmp.NewChunkWriter(&buf)

	if err := w.SendOnStatus(1, "status", "NetStream.Publish.Start", "publishing"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg, err := rtmp.NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.StreamID != 1 {
		t.Errorf("StreamID = %d, want 1 — onStatus rides the stream it describes", msg.StreamID)
	}

	values, err := amf.Decode(msg.Payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if values[0] != "onStatus" {
		t.Errorf("name = %#v", values[0])
	}
	info := values[3].(amf.Object)
	if info.String("code") != "NetStream.Publish.Start" {
		t.Errorf("code = %q", info.String("code"))
	}
}

func TestSendCommandError(t *testing.T) {
	var buf bytes.Buffer
	w := rtmp.NewChunkWriter(&buf)

	if err := w.SendCommandError(3, "NetStream.Publish.BadName", "stream key rejected"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg, _ := rtmp.NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
	values, err := amf.Decode(msg.Payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if values[0] != "_error" {
		t.Errorf("name = %#v, want _error", values[0])
	}
	info := values[3].(amf.Object)
	if info.String("level") != "error" {
		t.Errorf("level = %q, want error", info.String("level"))
	}
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `go test ./services/edge/ingest/internal/rtmp/...`
Expected: FAIL — `undefined: rtmp.DecodeCommand`.

- [ ] **Step 3: Implement commands**

Create `services/edge/ingest/internal/rtmp/command.go`:

```go
package rtmp

import (
	"fmt"
	"strings"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/amf"
)

// Command is a decoded AMF0 command message. Every command has a name
// and a transaction id; everything after that is command-specific.
type Command struct {
	Name          string
	TransactionID float64
	Args          []amf.Value
}

func DecodeCommand(payload []byte) (Command, error) {
	values, err := amf.Decode(payload)
	if err != nil {
		return Command{}, fmt.Errorf("rtmp: decode command: %w", err)
	}
	if len(values) < 2 {
		return Command{}, fmt.Errorf("rtmp: command has %d values, want at least 2", len(values))
	}

	name, ok := values[0].(string)
	if !ok {
		return Command{}, fmt.Errorf("rtmp: command name is %T, want string", values[0])
	}
	txID, ok := values[1].(float64)
	if !ok {
		return Command{}, fmt.Errorf("rtmp: transaction id is %T, want number", values[1])
	}

	return Command{Name: name, TransactionID: txID, Args: values[2:]}, nil
}

// StreamKeyFromPublish extracts the stream key from a publish command.
//
// The publish command's arguments are (commandObject, publishingName,
// publishingType). The publishing name is what the broadcaster typed
// into the "Stream Key" field, and clients append query parameters to it
// when the ingest URL had any — so everything from the first '?' is
// stripped.
func StreamKeyFromPublish(args []amf.Value) (string, error) {
	if len(args) < 2 {
		return "", fmt.Errorf("rtmp: publish has %d arguments, want at least 2", len(args))
	}

	name, ok := args[1].(string)
	if !ok {
		return "", fmt.Errorf("rtmp: publishing name is %T, want string", args[1])
	}

	if i := strings.IndexByte(name, '?'); i >= 0 {
		name = name[:i]
	}
	if name == "" {
		return "", fmt.Errorf("rtmp: publishing name is empty")
	}
	return name, nil
}

// SendConnectSuccess answers a connect command.
//
// The fmsVer and capabilities values are what every server reports;
// some clients parse them and a few older ones refuse an unfamiliar
// shape. objectEncoding 0 tells the client to keep speaking AMF0, which
// is the only encoding this server decodes.
func (cw *ChunkWriter) SendConnectSuccess(txID float64) error {
	payload, err := amf.Encode(nil,
		"_result",
		txID,
		amf.Object{
			{Key: "fmsVer", Value: "FMS/3,5,7,7009"},
			{Key: "capabilities", Value: float64(31)},
			{Key: "mode", Value: float64(1)},
		},
		amf.Object{
			{Key: "level", Value: "status"},
			{Key: "code", Value: "NetConnection.Connect.Success"},
			{Key: "description", Value: "Connection succeeded."},
			{Key: "objectEncoding", Value: float64(0)},
		},
	)
	if err != nil {
		return err
	}
	return cw.WriteMessage(csidCommand, Message{TypeID: MsgCommandAMF0, StreamID: 0, Payload: payload})
}

// SendCreateStreamSuccess answers createStream with the id the client
// should use for subsequent stream messages.
func (cw *ChunkWriter) SendCreateStreamSuccess(txID float64, streamID uint32) error {
	payload, err := amf.Encode(nil, "_result", txID, nil, float64(streamID))
	if err != nil {
		return err
	}
	return cw.WriteMessage(csidCommand, Message{TypeID: MsgCommandAMF0, StreamID: 0, Payload: payload})
}

// SendOnStatus reports a stream status change. Publishers wait for
// NetStream.Publish.Start before sending media.
func (cw *ChunkWriter) SendOnStatus(streamID uint32, level, code, description string) error {
	payload, err := amf.Encode(nil,
		"onStatus",
		float64(0), // status messages carry no transaction
		nil,
		amf.Object{
			{Key: "level", Value: level},
			{Key: "code", Value: code},
			{Key: "description", Value: description},
		},
	)
	if err != nil {
		return err
	}
	return cw.WriteMessage(csidCommand, Message{TypeID: MsgCommandAMF0, StreamID: streamID, Payload: payload})
}

// SendCommandError rejects a command. Sent before hanging up on a
// publisher whose key did not validate, so the encoder shows a reason
// rather than a bare disconnect.
func (cw *ChunkWriter) SendCommandError(txID float64, code, description string) error {
	payload, err := amf.Encode(nil,
		"_error",
		txID,
		nil,
		amf.Object{
			{Key: "level", Value: "error"},
			{Key: "code", Value: code},
			{Key: "description", Value: description},
		},
	)
	if err != nil {
		return err
	}
	return cw.WriteMessage(csidCommand, Message{TypeID: MsgCommandAMF0, StreamID: 0, Payload: payload})
}
```

- [ ] **Step 4: Run it to verify it passes**

Run: `go test ./services/edge/ingest/internal/rtmp/... -race -count=1 -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add services/edge/ingest/internal/rtmp
git commit -m "feat(ingest): RTMP command decoding and connect/publish responses"
```

---

### Task 18: The connection loop and the RTMP server

**Files:**

- Create: `services/edge/ingest/internal/rtmp/conn.go`
- Create: `services/edge/ingest/internal/rtmp/server.go`
- Test: `services/edge/ingest/internal/rtmp/server_test.go`
- Modify: `services/edge/ingest/cmd/ingest/main.go`

**Interfaces:**

- Consumes: everything from Tasks 10–17.
- Produces:
  - `type Authenticator interface { ValidateStreamKey(context.Context, string) (auth.Channel, error); StartSession(context.Context, string, string) (string, error); EndSession(context.Context, string, session.EndReason) error }`
  - `type Options struct { Addr string; Auth Authenticator; NewSink func(*session.Session) pipeline.Sink; BufferFrames int; IngestNode string; IdleTimeout, PublishReadTimeout time.Duration; WindowAckSize, ChunkSize uint32; Logger *slog.Logger }`
  - `func NewServer(opts Options) *Server`
  - `(*Server).ListenAndServe() error`, `.Shutdown(ctx context.Context) error`, `.Addr() string`

- [ ] **Step 1: Write the connection handler**

Create `services/edge/ingest/internal/rtmp/conn.go`:

```go
package rtmp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/auth"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/metrics"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
)

// Authenticator is the part of control that ingest needs. Narrow on
// purpose: it is the seam tests substitute.
type Authenticator interface {
	ValidateStreamKey(ctx context.Context, key string) (auth.Channel, error)
	StartSession(ctx context.Context, channelID, node string) (string, error)
	EndSession(ctx context.Context, sessionID string, reason session.EndReason) error
}

// defaultStreamID is the stream id handed out by createStream. One
// publisher publishes one stream, so it never varies.
const defaultStreamID uint32 = 1

type conn struct {
	net  net.Conn
	opts Options
	log  *slog.Logger

	sess *session.Session
	r    *ChunkReader
	w    *ChunkWriter
	ack  *AckWindow
	pipe *pipeline.Pipeline
}

func (c *conn) serve(ctx context.Context) {
	defer c.net.Close()

	tracer := otel.Tracer("ingest")
	ctx, span := tracer.Start(ctx, "rtmp.connection",
		trace.WithAttributes(attribute.String("net.peer.addr", c.sess.RemoteAddr)))
	defer span.End()

	if err := c.run(ctx); err != nil && !errors.Is(err, io.EOF) {
		c.log.Info("connection ended", "error", err, "remote", c.sess.RemoteAddr)
		span.RecordError(err)
	}

	c.finish(context.WithoutCancel(ctx))
}

func (c *conn) run(ctx context.Context) error {
	// The handshake gets the idle budget: a peer that connects and says
	// nothing must not hold a goroutine and a socket indefinitely.
	if err := c.net.SetReadDeadline(time.Now().Add(c.opts.IdleTimeout)); err != nil {
		return err
	}
	if err := Handshake(c.net); err != nil {
		return err
	}
	if err := c.sess.Transition(session.StateConnected); err != nil {
		return err
	}

	for {
		deadline := c.opts.IdleTimeout
		if c.sess.State() == session.StatePublishing {
			// A publisher that stops sending is a different failure from
			// one that never started, and gets a tighter budget.
			deadline = c.opts.PublishReadTimeout
		}
		if err := c.net.SetReadDeadline(time.Now().Add(deadline)); err != nil {
			return err
		}

		msg, err := c.r.ReadMessage()
		if err != nil {
			return c.classifyReadError(err)
		}

		if c.ack.Due(c.r.BytesRead()) {
			// Without this the publisher stalls once its unacknowledged
			// window fills — silently, on both sides.
			if err := c.w.SendAck(c.r.BytesRead()); err != nil {
				return fmt.Errorf("send ack: %w", err)
			}
		}

		if err := c.handle(ctx, msg); err != nil {
			return err
		}

		if c.pipe != nil {
			if err := c.pipe.Err(); err != nil {
				c.sess.End(session.EndDownstreamFailure)
				return fmt.Errorf("downstream failed: %w", err)
			}
		}
	}
}

// classifyReadError turns a transport error into the reason the session
// row will record.
func (c *conn) classifyReadError(err error) error {
	var netErr net.Error
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		c.sess.End(session.EndPublisherDisconnected)
	case errors.As(err, &netErr) && netErr.Timeout():
		if c.sess.State() == session.StatePublishing {
			c.sess.End(session.EndReadTimeout)
		} else {
			c.sess.End(session.EndIdleTimeout)
		}
	default:
		c.sess.End(session.EndPublisherDisconnected)
	}
	return err
}

func (c *conn) handle(ctx context.Context, msg *Message) error {
	switch msg.TypeID {
	case MsgSetChunkSize:
		if len(msg.Payload) < 4 {
			return fmt.Errorf("rtmp: short Set Chunk Size")
		}
		size := uint32(msg.Payload[0])<<24 | uint32(msg.Payload[1])<<16 |
			uint32(msg.Payload[2])<<8 | uint32(msg.Payload[3])
		return c.r.SetChunkSize(size)

	case MsgWindowAckSize, MsgSetPeerBandwidth, MsgAck, MsgAbort, MsgUserControl:
		// Nothing to do; the peer telling us its own limits does not
		// change our behaviour.
		return nil

	case MsgCommandAMF0:
		cmd, err := DecodeCommand(msg.Payload)
		if err != nil {
			return err
		}
		return c.handleCommand(ctx, cmd)

	case MsgDataAMF0:
		c.submit(pipeline.Frame{Kind: pipeline.KindMetadata, Timestamp: msg.Timestamp, Payload: msg.Payload})
		return nil

	case MsgAudio:
		c.submit(pipeline.Frame{Kind: pipeline.KindAudio, Timestamp: msg.Timestamp, Payload: msg.Payload})
		return nil

	case MsgVideo:
		c.submit(pipeline.Frame{
			Kind:      pipeline.KindVideo,
			Timestamp: msg.Timestamp,
			Keyframe:  pipeline.IsKeyframe(msg.Payload),
			Payload:   msg.Payload,
		})
		return nil

	default:
		c.log.Debug("ignoring unhandled message type", "type", msg.TypeID)
		return nil
	}
}

func (c *conn) submit(f pipeline.Frame) {
	if c.pipe == nil {
		return // media before publish; the client is confused, we are not
	}
	c.pipe.Submit(f)
}

func (c *conn) handleCommand(ctx context.Context, cmd Command) error {
	switch cmd.Name {
	case "connect":
		// Order matters to real clients: limits first, then the result.
		if err := c.w.SendWindowAckSize(c.opts.WindowAckSize); err != nil {
			return err
		}
		if err := c.w.SendSetPeerBandwidth(c.opts.WindowAckSize, 2); err != nil {
			return err
		}
		if err := c.w.SendSetChunkSize(c.opts.ChunkSize); err != nil {
			return err
		}
		return c.w.SendConnectSuccess(cmd.TransactionID)

	case "createStream":
		return c.w.SendCreateStreamSuccess(cmd.TransactionID, defaultStreamID)

	case "publish":
		return c.handlePublish(ctx, cmd)

	case "deleteStream", "closeStream", "FCUnpublish":
		c.sess.End(session.EndPublisherDisconnected)
		return io.EOF

	case "releaseStream", "FCPublish":
		// Legacy Flash Media Server commands. OBS sends them and ignores
		// whether they are answered.
		return nil

	default:
		c.log.Debug("ignoring unhandled command", "command", cmd.Name)
		return nil
	}
}

func (c *conn) handlePublish(ctx context.Context, cmd Command) error {
	if c.opts.draining() {
		metrics.RecordRejection(ctx, metrics.ReasonDraining)
		_ = c.w.SendCommandError(cmd.TransactionID, "NetStream.Publish.Denied", "server is draining")
		return errors.New("rtmp: refusing publish while draining")
	}

	key, err := StreamKeyFromPublish(cmd.Args)
	if err != nil {
		metrics.RecordRejection(ctx, metrics.ReasonBadPublishCommand)
		_ = c.w.SendCommandError(cmd.TransactionID, "NetStream.Publish.BadName", "malformed publish command")
		return err
	}

	channel, err := c.opts.Auth.ValidateStreamKey(ctx, key)
	if err != nil {
		// Fail closed. Every error path below rejects; none admits.
		reason := metrics.ReasonControlUnavailable
		switch {
		case errors.Is(err, auth.ErrInvalidKey):
			reason = metrics.ReasonInvalidKey
		case errors.Is(err, auth.ErrBreakerOpen):
			reason = metrics.ReasonBreakerOpen
		}
		metrics.RecordRejection(ctx, reason)

		// The same message whatever the reason: a publisher must not be
		// able to distinguish "wrong key" from "control is down".
		_ = c.w.SendCommandError(cmd.TransactionID, "NetStream.Publish.BadName", "stream key rejected")
		c.log.Warn("publish rejected", "reason", reason, "remote", c.sess.RemoteAddr)
		return fmt.Errorf("publish rejected: %w", err)
	}

	c.sess.ChannelID = channel.ID
	c.sess.ChannelSlug = channel.Slug
	c.sess.StreamName = key

	if err := c.sess.Transition(session.StatePublishing); err != nil {
		return err
	}

	// Session bookkeeping fails open: an error here loses a row, and
	// losing a row is not worth ending a broadcast over.
	sessionID, err := c.opts.Auth.StartSession(ctx, channel.ID, c.opts.IngestNode)
	if err != nil {
		c.log.Error("could not open session row, continuing anyway",
			"error", err, "channel", channel.Slug)
	}
	c.sess.ID = sessionID

	c.pipe = pipeline.New(c.opts.NewSink(c.sess), c.opts.BufferFrames, c.log)
	c.pipe.Start(ctx)

	if metrics.SessionsActive != nil {
		metrics.SessionsActive.Add(ctx, 1)
	}

	if err := c.w.SendStreamBegin(defaultStreamID); err != nil {
		return err
	}
	if err := c.w.SendOnStatus(defaultStreamID, "status", "NetStream.Publish.Start", "publishing"); err != nil {
		return err
	}

	c.log.Info("publishing", "channel", channel.Slug, "session", sessionID, "remote", c.sess.RemoteAddr)
	return nil
}

// finish runs once per connection, whatever ended it.
func (c *conn) finish(ctx context.Context) {
	reason, first := c.sess.End(session.EndPublisherDisconnected)

	if c.pipe != nil {
		if err := c.pipe.Close(ctx); err != nil {
			c.log.Warn("pipeline close failed", "error", err)
		}
		if dropped := c.pipe.Dropped(); dropped > 0 {
			c.log.Warn("session dropped frames", "dropped", dropped, "session", c.sess.ID)
		}
		if metrics.SessionsActive != nil {
			metrics.SessionsActive.Add(ctx, -1)
		}
	}

	// Only the caller that actually ended the session reports it, so a
	// racing shutdown does not send EndSession twice.
	if first && c.sess.ID != "" {
		if err := c.opts.Auth.EndSession(ctx, c.sess.ID, reason); err != nil {
			c.log.Error("could not close session row", "error", err, "session", c.sess.ID)
		}
	}
}
```

- [ ] **Step 2: Write the server**

Create `services/edge/ingest/internal/rtmp/server.go`:

```go
package rtmp

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
)

// Options configures the RTMP server. Every timeout and size is
// explicit; none of them has a hidden default.
type Options struct {
	Addr string
	Auth Authenticator

	// NewSink builds the downstream consumer for one session. Phase 1a
	// returns pipeline.DiscardSink; Phase 1b returns the transcoder
	// client.
	NewSink func(*session.Session) pipeline.Sink

	BufferFrames int
	IngestNode   string

	IdleTimeout        time.Duration
	PublishReadTimeout time.Duration

	// WindowAckSize is how many bytes we accept before acknowledging.
	// 2500000 is what every server in the wild advertises.
	WindowAckSize uint32

	// ChunkSize is what we ask the peer to use. 4096 matches OBS.
	ChunkSize uint32

	Logger *slog.Logger

	draining func() bool
}

// Server accepts RTMP publishers.
type Server struct {
	opts     Options
	ln       net.Listener
	draining atomic.Bool

	mu    sync.Mutex
	conns map[*conn]struct{}
	wg    sync.WaitGroup
}

func NewServer(opts Options) *Server {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.WindowAckSize == 0 {
		opts.WindowAckSize = 2_500_000
	}
	if opts.ChunkSize == 0 {
		opts.ChunkSize = 4096
	}
	if opts.NewSink == nil {
		opts.NewSink = func(*session.Session) pipeline.Sink { return pipeline.DiscardSink{} }
	}

	s := &Server{opts: opts, conns: make(map[*conn]struct{})}
	s.opts.draining = s.draining.Load
	return s
}

// Addr reports the bound address, which is how tests find the port when
// Addr was ":0".
func (s *Server) Addr() string {
	if s.ln == nil {
		return s.opts.Addr
	}
	return s.ln.Addr().String()
}

// Listen binds the socket. Split from ListenAndServe so callers can
// discover the port, and so a bind failure surfaces before the goroutine
// starts.
func (s *Server) Listen() error {
	ln, err := net.Listen("tcp", s.opts.Addr)
	if err != nil {
		return err
	}
	s.ln = ln
	return nil
}

func (s *Server) ListenAndServe() error {
	if s.ln == nil {
		if err := s.Listen(); err != nil {
			return err
		}
	}
	return s.Serve()
}

func (s *Server) Serve() error {
	for {
		netConn, err := s.ln.Accept()
		if err != nil {
			if s.draining.Load() || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}

		c := &conn{
			net:  netConn,
			opts: s.opts,
			log:  s.opts.Logger,
			sess: session.New(netConn.RemoteAddr().String()),
			r:    NewChunkReader(netConn),
			w:    NewChunkWriter(netConn),
			ack:  NewAckWindow(s.opts.WindowAckSize),
		}

		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
			}()
			c.serve(context.Background())
		}()
	}
}

// Shutdown stops accepting publishers and waits for the live ones to
// finish, up to ctx's deadline.
//
// Live sessions are NOT cut off immediately: a broadcaster mid-stream
// gets to keep streaming until the deadline, and only then is dropped.
// That is the opposite of the HTTP server's behaviour, and deliberately
// so — an HTTP request lasts milliseconds, a broadcast lasts hours, and
// the useful guarantee here is "no new publishers" rather than "wait for
// everyone".
func (s *Server) Shutdown(ctx context.Context) error {
	s.draining.Store(true)

	if s.ln != nil {
		if err := s.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			return err
		}
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.opts.Logger.Warn("shutdown deadline reached, closing live sessions")
		s.mu.Lock()
		for c := range s.conns {
			c.sess.End(session.EndServerShutdown)
			_ = c.net.Close()
		}
		s.mu.Unlock()
		<-done
		return ctx.Err()
	}
}
```

- [ ] **Step 3: Write the failing end-to-end server test**

Create `services/edge/ingest/internal/rtmp/server_test.go`. This drives a real listener with a real client, which is what makes it worth having.

```go
package rtmp_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/amf"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/auth"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/rtmp"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
)

// --- test doubles -----------------------------------------------------

type fakeAuth struct {
	mu sync.Mutex

	validate  func(string) (auth.Channel, error)
	started   []string
	ended     []session.EndReason
	sessionID string
	startErr  error
}

func (f *fakeAuth) ValidateStreamKey(_ context.Context, key string) (auth.Channel, error) {
	return f.validate(key)
}

func (f *fakeAuth) StartSession(_ context.Context, channelID, _ string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = append(f.started, channelID)
	if f.startErr != nil {
		return "", f.startErr
	}
	return f.sessionID, nil
}

func (f *fakeAuth) EndSession(_ context.Context, _ string, reason session.EndReason) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ended = append(f.ended, reason)
	return nil
}

func (f *fakeAuth) endReasons() []session.EndReason {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]session.EndReason(nil), f.ended...)
}

type collectSink struct {
	mu     sync.Mutex
	frames []pipeline.Frame
}

func (s *collectSink) Write(_ context.Context, f pipeline.Frame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frames = append(s.frames, f)
	return nil
}

func (s *collectSink) Close(context.Context) error { return nil }

func (s *collectSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.frames)
}

// --- a minimal RTMP client, enough to publish -------------------------

type testClient struct {
	t    *testing.T
	conn net.Conn
	w    *rtmp.ChunkWriter
	r    *rtmp.ChunkReader
}

func dial(t *testing.T, addr string) *testClient {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	if err := c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}

	// Client handshake: C0+C1, read S0+S1+S2, send C2.
	c0c1 := make([]byte, 1+rtmp.HandshakeSize)
	c0c1[0] = 0x03
	for i := 1; i < len(c0c1); i++ {
		c0c1[i] = byte(i)
	}
	if _, err := c.Write(c0c1); err != nil {
		t.Fatalf("write C0+C1: %v", err)
	}

	s0s1s2 := make([]byte, 1+rtmp.HandshakeSize*2)
	if _, err := io.ReadFull(c, s0s1s2); err != nil {
		t.Fatalf("read S0+S1+S2: %v", err)
	}
	if s0s1s2[0] != 0x03 {
		t.Fatalf("S0 = %d, want 3", s0s1s2[0])
	}
	if !bytes.Equal(s0s1s2[1+rtmp.HandshakeSize:], c0c1[1:]) {
		t.Fatal("S2 did not echo C1")
	}
	if _, err := c.Write(s0s1s2[1 : 1+rtmp.HandshakeSize]); err != nil {
		t.Fatalf("write C2: %v", err)
	}

	return &testClient{t: t, conn: c, w: rtmp.NewChunkWriter(c), r: rtmp.NewChunkReader(c)}
}

func (tc *testClient) command(values ...amf.Value) {
	tc.t.Helper()
	payload, err := amf.Encode(nil, values...)
	if err != nil {
		tc.t.Fatalf("encode: %v", err)
	}
	if err := tc.w.WriteMessage(3, rtmp.Message{TypeID: rtmp.MsgCommandAMF0, Payload: payload}); err != nil {
		tc.t.Fatalf("write command: %v", err)
	}
}

// awaitStatus reads until it sees an onStatus or _error with the given
// code, so tests do not depend on how many control messages precede it.
func (tc *testClient) awaitStatus(code string) bool {
	tc.t.Helper()
	deadline := time.Now().Add(3 * time.Second)

	for time.Now().Before(deadline) {
		msg, err := tc.r.ReadMessage()
		if err != nil {
			return false
		}
		if msg.TypeID == rtmp.MsgSetChunkSize && len(msg.Payload) >= 4 {
			size := uint32(msg.Payload[0])<<24 | uint32(msg.Payload[1])<<16 |
				uint32(msg.Payload[2])<<8 | uint32(msg.Payload[3])
			if err := tc.r.SetChunkSize(size); err != nil {
				tc.t.Fatalf("set chunk size: %v", err)
			}
			continue
		}
		if msg.TypeID != rtmp.MsgCommandAMF0 {
			continue
		}
		values, err := amf.Decode(msg.Payload)
		if err != nil || len(values) < 4 {
			continue
		}
		if info, ok := values[3].(amf.Object); ok && info.String("code") == code {
			return true
		}
	}
	return false
}

func (tc *testClient) publish(key string) {
	tc.t.Helper()
	tc.command("connect", float64(1), amf.Object{{Key: "app", Value: "live"}})
	tc.command("createStream", float64(2), nil)
	tc.command("publish", float64(3), nil, key, "live")
}

func (tc *testClient) sendVideo(keyframe bool, timestamp uint32) {
	tc.t.Helper()
	first := byte(0x27)
	if keyframe {
		first = 0x17
	}
	if err := tc.w.WriteMessage(6, rtmp.Message{
		TypeID:    rtmp.MsgVideo,
		StreamID:  1,
		Timestamp: timestamp,
		Payload:   []byte{first, 0x01, 0x00, 0x00, 0x00},
	}); err != nil {
		tc.t.Fatalf("write video: %v", err)
	}
}

// --- tests ------------------------------------------------------------

func startServer(t *testing.T, a *fakeAuth, sink pipeline.Sink) *rtmp.Server {
	t.Helper()

	srv := rtmp.NewServer(rtmp.Options{
		Addr:               "127.0.0.1:0",
		Auth:               a,
		NewSink:            func(*session.Session) pipeline.Sink { return sink },
		BufferFrames:       64,
		IngestNode:         "test-node",
		IdleTimeout:        3 * time.Second,
		PublishReadTimeout: 3 * time.Second,
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err := srv.Listen(); err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return srv
}

func TestPublishHappyPath(t *testing.T) {
	a := &fakeAuth{
		sessionID: "sess-123",
		validate: func(key string) (auth.Channel, error) {
			if key != "dtv_good" {
				return auth.Channel{}, auth.ErrInvalidKey
			}
			return auth.Channel{ID: "chan-1", Slug: "douglas"}, nil
		},
	}
	sink := &collectSink{}
	srv := startServer(t, a, sink)

	tc := dial(t, srv.Addr())
	tc.publish("dtv_good")

	if !tc.awaitStatus("NetStream.Publish.Start") {
		t.Fatal("never received NetStream.Publish.Start")
	}

	tc.sendVideo(true, 0)
	tc.sendVideo(false, 33)
	time.Sleep(200 * time.Millisecond)

	if sink.count() != 2 {
		t.Errorf("sink received %d frames, want 2", sink.count())
	}

	a.mu.Lock()
	started := append([]string(nil), a.started...)
	a.mu.Unlock()
	if len(started) != 1 || started[0] != "chan-1" {
		t.Errorf("StartSession called with %v, want [chan-1]", started)
	}

	_ = tc.conn.Close()
	time.Sleep(300 * time.Millisecond)

	reasons := a.endReasons()
	if len(reasons) != 1 {
		t.Fatalf("EndSession called %d times, want 1", len(reasons))
	}
	if reasons[0] != session.EndPublisherDisconnected {
		t.Errorf("end reason = %s, want %s", reasons[0], session.EndPublisherDisconnected)
	}
}

// The failure direction the spec is most specific about.
func TestPublishFailsClosedWhenControlIsDown(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
	}{
		{"invalid key", auth.ErrInvalidKey},
		{"control unavailable", auth.ErrUnavailable},
		{"breaker open", auth.ErrBreakerOpen},
	} {
		t.Run(tt.name, func(t *testing.T) {
			a := &fakeAuth{validate: func(string) (auth.Channel, error) { return auth.Channel{}, tt.err }}
			sink := &collectSink{}
			srv := startServer(t, a, sink)

			tc := dial(t, srv.Addr())
			tc.publish("dtv_whatever")

			if !tc.awaitStatus("NetStream.Publish.BadName") {
				t.Fatal("expected the publish to be rejected")
			}

			// Media sent anyway must go nowhere.
			tc.sendVideo(true, 0)
			time.Sleep(200 * time.Millisecond)

			if sink.count() != 0 {
				t.Errorf("sink received %d frames after a rejected publish, want 0", sink.count())
			}

			a.mu.Lock()
			started := len(a.started)
			a.mu.Unlock()
			if started != 0 {
				t.Errorf("StartSession called %d times for a rejected publish, want 0", started)
			}
		})
	}
}

// Session bookkeeping fails open — the broadcast survives a control
// outage that happens after validation succeeded.
func TestPublishSurvivesStartSessionFailure(t *testing.T) {
	a := &fakeAuth{
		startErr: errors.New("control down"),
		validate: func(string) (auth.Channel, error) {
			return auth.Channel{ID: "chan-1", Slug: "douglas"}, nil
		},
	}
	sink := &collectSink{}
	srv := startServer(t, a, sink)

	tc := dial(t, srv.Addr())
	tc.publish("dtv_good")

	if !tc.awaitStatus("NetStream.Publish.Start") {
		t.Fatal("a failed StartSession ended the broadcast; it must fail open")
	}

	tc.sendVideo(true, 0)
	time.Sleep(200 * time.Millisecond)
	if sink.count() != 1 {
		t.Errorf("sink received %d frames, want 1", sink.count())
	}
}

func TestShutdownRefusesNewPublishers(t *testing.T) {
	a := &fakeAuth{
		sessionID: "sess-1",
		validate: func(string) (auth.Channel, error) {
			return auth.Channel{ID: "chan-1", Slug: "douglas"}, nil
		},
	}
	srv := startServer(t, a, &collectSink{})
	addr := srv.Addr()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	if _, err := net.Dial("tcp", addr); err == nil {
		t.Fatal("listener still accepting after shutdown")
	}
}

func TestIdleConnectionIsClosed(t *testing.T) {
	a := &fakeAuth{validate: func(string) (auth.Channel, error) { return auth.Channel{}, auth.ErrInvalidKey }}

	srv := rtmp.NewServer(rtmp.Options{
		Addr:               "127.0.0.1:0",
		Auth:               a,
		BufferFrames:       8,
		IngestNode:         "test-node",
		IdleTimeout:        300 * time.Millisecond,
		PublishReadTimeout: 300 * time.Millisecond,
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err := srv.Listen(); err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})

	c, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	// Connect and then say nothing at all.
	if err := c.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1)
	if _, err := c.Read(buf); err == nil {
		t.Fatal("expected the server to hang up on an idle connection")
	}
}
```

- [ ] **Step 4: Run it to verify it fails, then passes**

Run: `go test ./services/edge/ingest/internal/rtmp/... -race -count=1 -v`
Expected first: FAIL — `undefined: rtmp.NewServer`.
After Steps 1–2 are in place: PASS — all rtmp tests including 5 server tests.

- [ ] **Step 5: Wire the RTMP server into `main.go`**

Replace the body of `run()` in `services/edge/ingest/cmd/ingest/main.go`, keeping the existing telemetry/health/HTTP structure and adding the marked sections:

```go
func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := shutdown.WaitForSignal(context.Background())
	defer stop()

	teardown := shutdown.New(cfg.ShutdownTimeout - cfg.DrainDelay)

	// 1. Telemetry first — everything after this is observable.
	telemetryShutdown, err := telemetry.Init(ctx, telemetry.FromEnv(serviceName))
	if err != nil {
		return err
	}
	teardown.AddNonCritical("telemetry", telemetryShutdown)

	if err := metrics.Init(); err != nil {
		return err
	}

	// 2. control client. grpc.NewClient does not dial eagerly, so an
	//    unreachable control does not stop ingest from starting — it
	//    makes publishes fail closed, which is the correct behaviour.
	cc, err := grpc.NewClient(cfg.ControlAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	if err != nil {
		return fmt.Errorf("dial control: %w", err)
	}
	teardown.Add("control-client", func(context.Context) error { return cc.Close() })

	authClient := auth.New(cc, cfg.ControlTimeout, cfg.SessionTimeout, auth.NewBreaker(5, 10*time.Second))

	// 3. Health registry. Readiness deliberately has no control check:
	//    ingest can serve a draining stream without control, and failing
	//    readiness on a control blip would pull every ingest pod out of
	//    rotation at once.
	reg := health.New()

	// 4. RTMP server, registered before HTTP so it drains after it.
	rtmpSrv := rtmp.NewServer(rtmp.Options{
		Addr:               fmt.Sprintf(":%d", cfg.RTMPPort),
		Auth:               authClient,
		NewSink:            func(*session.Session) pipeline.Sink { return pipeline.DiscardSink{} },
		BufferFrames:       cfg.PipelineBufferFrames,
		IngestNode:         cfg.IngestNode,
		IdleTimeout:        cfg.IdleTimeout,
		PublishReadTimeout: cfg.PublishReadTimeout,
		Logger:             slog.Default(),
	})
	if err := rtmpSrv.Listen(); err != nil {
		return fmt.Errorf("listen rtmp: %w", err)
	}
	teardown.Add("rtmp-server", func(ctx context.Context) error {
		return rtmpSrv.Shutdown(ctx)
	})

	// 5. HTTP server, registered last so it drains first.
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", health.LivenessHandler())
	mux.Handle("GET /readyz", reg.ReadinessHandler())

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.HTTPPort),
		Handler:      mux,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}
	teardown.Add("http-server", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	errCh := make(chan error, 2) // buffered: neither goroutine may block on exit
	go func() {
		slog.Info("listening", "addr", srv.Addr, "protocol", "http", "service", serviceName)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		slog.Info("listening", "addr", rtmpSrv.Addr(), "protocol", "rtmp", "service", serviceName)
		if err := rtmpSrv.Serve(); err != nil {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		slog.Info("shutdown signal received, draining",
			"timeout", cfg.ShutdownTimeout.String(),
			"drain_delay", cfg.DrainDelay.String())
	}

	reg.BeginDraining()
	slog.Info("readiness failing, waiting for endpoint removal to propagate",
		"drain_delay", cfg.DrainDelay.String())

	timer := time.NewTimer(cfg.DrainDelay)
	defer timer.Stop()
	<-timer.C

	return teardown.Execute(context.Background())
}
```

Add the imports this needs:

```go
	"fmt"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/auth"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/metrics"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/rtmp"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
```

and remove the now-unused `itoa` helper.

- [ ] **Step 6: Add the gRPC instrumentation dependency**

```bash
go get go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc@latest
go mod tidy
```

This is what carries trace context across the `ingest → control` boundary. Without it the trace dies at the RPC and the cross-language hop — the interesting part — is invisible.

- [ ] **Step 7: Verify the whole service**

```bash
go build ./services/edge/ingest/...
go vet ./services/edge/ingest/...
go test ./services/edge/ingest/... -race -count=1
```

Expected: PASS throughout.

- [ ] **Step 8: Commit**

```bash
git add services/edge/ingest go.mod go.sum
git commit -m "feat(ingest): RTMP connection loop, server lifecycle and main wiring"
```

---

# Part C — Ship it

---

### Task 19: Image, manifests, and the RTMP port

**Files:**

- Create: `services/edge/ingest/Dockerfile`
- Create: `infra/k8s/base/postgres.yaml`
- Modify: `infra/k8s/base/kustomization.yaml`
- Create: `infra/k8s/services/control/{deployment,service,kustomization}.yaml`
- Create: `infra/k8s/services/ingest/{deployment,service,kustomization}.yaml`
- Create: `infra/k8s/jobs/control-migrate.yaml`
- Modify: `infra/k3d/cluster.yaml`
- Modify: `Makefile`
- Modify: `.env.example`

**Interfaces:**

- Consumes: the `ingest` binary (Task 18), `control`'s existing Dockerfile.
- Produces: `make deploy-control`, `make deploy-ingest`, `make migrate`, `make run-ingest`, `make test-int`.

- [ ] **Step 1: Write the ingest Dockerfile**

Create `services/edge/ingest/Dockerfile`, mirroring ws-gateway's:

```dockerfile
# syntax=docker/dockerfile:1
FROM golang:1.26-alpine AS builder
WORKDIR /src

# Dependency layer — cached until go.mod/go.sum change.
COPY go.mod go.sum ./
RUN go mod download

# Source layers, narrowest first.
COPY packages/go ./packages/go
COPY packages/proto/gen/go ./packages/proto/gen/go
COPY services/edge/ingest ./services/edge/ingest

ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w" \
      -o /out/ingest \
      ./services/edge/ingest/cmd/ingest

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/ingest /ingest
# Numeric, not `nonroot:nonroot`: with runAsNonRoot the kubelet must
# verify the user is non-root before starting the container, and it
# cannot resolve names from the image's /etc/passwd. 65532 is
# distroless's nonroot uid/gid.
USER 65532:65532
EXPOSE 8080 1935
ENTRYPOINT ["/ingest"]
```

Note the extra `COPY packages/proto/gen/go` — ws-gateway does not need it, `ingest` does, because it imports the generated `streamv1` package.

- [ ] **Step 2: Build it**

```bash
docker build -f services/edge/ingest/Dockerfile -t ingest:test .
```

Expected: success. If the build fails on a missing `streamv1` import, the proto COPY line is wrong.

**Do not run this while the observability stack is up.** The 6 GB VM was measured at load average 64 doing exactly this; scale the stack down first or build with the cluster stopped.

- [ ] **Step 3: Add a development Postgres to the cluster**

Create `infra/k8s/base/postgres.yaml`:

```yaml
# Development Postgres for the local cluster and CI smoke run.
#
# Single replica, emptyDir storage, password in plain text. This is
# deliberately NOT a production database — it exists so the in-cluster
# smoke test can exercise migrations and the control hop end to end.
# A real deployment gets an operator or a managed instance.
apiVersion: v1
kind: Service
metadata:
  name: postgres
  namespace: dougtv
spec:
  selector:
    app.kubernetes.io/name: postgres
  ports:
    - name: postgres
      port: 5432
      targetPort: postgres
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: postgres
  namespace: dougtv
  labels:
    app.kubernetes.io/name: postgres
    app.kubernetes.io/part-of: dougtv
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: postgres
  template:
    metadata:
      labels:
        app.kubernetes.io/name: postgres
    spec:
      containers:
        - name: postgres
          image: postgres:16-alpine
          ports:
            - name: postgres
              containerPort: 5432
          env:
            - name: POSTGRES_USER
              value: dougtv
            - name: POSTGRES_PASSWORD
              value: dougtv
            - name: POSTGRES_DB
              value: dougtv
            - name: PGDATA
              value: /var/lib/postgresql/data/pgdata
          volumeMounts:
            - name: data
              mountPath: /var/lib/postgresql/data
          readinessProbe:
            exec:
              command: ['pg_isready', '-U', 'dougtv']
            initialDelaySeconds: 3
            periodSeconds: 5
          resources:
            requests:
              cpu: 50m
              memory: 128Mi
            limits:
              memory: 512Mi
      volumes:
        - name: data
          emptyDir: {}
---
apiVersion: v1
kind: Secret
metadata:
  name: control-database
  namespace: dougtv
type: Opaque
stringData:
  DATABASE_URL: postgres://dougtv:dougtv@postgres.dougtv.svc.cluster.local:5432/dougtv
```

Add `postgres.yaml` to the `resources` list in `infra/k8s/base/kustomization.yaml`.

- [ ] **Step 4: Write the migration Job**

Create `infra/k8s/jobs/control-migrate.yaml`:

```yaml
# Migrations run as a Job before rollout, never as an init container.
#
# An init container runs once per replica, so N replicas race the same
# migration on every restart. A Job runs once, and its completion is
# something `kubectl wait` can gate a rollout on.
apiVersion: batch/v1
kind: Job
metadata:
  name: control-migrate
  namespace: dougtv
spec:
  backoffLimit: 3
  template:
    metadata:
      labels:
        app.kubernetes.io/name: control-migrate
    spec:
      restartPolicy: Never
      containers:
        - name: migrate
          image: k3d-dougtv-registry:5000/control:dev
          imagePullPolicy: IfNotPresent
          command: ['node', 'dist/cli/migrate.js']
          envFrom:
            - secretRef:
                name: control-database
          resources:
            requests:
              cpu: 50m
              memory: 128Mi
            limits:
              memory: 512Mi
```

- [ ] **Step 5: Write the control manifests**

Create `infra/k8s/services/control/service.yaml`:

```yaml
apiVersion: v1
kind: Service
metadata:
  name: control
  namespace: dougtv
  labels:
    app.kubernetes.io/name: control
spec:
  selector:
    app.kubernetes.io/name: control
  ports:
    - name: http
      port: 3000
      targetPort: http
    - name: grpc
      port: 50051
      targetPort: grpc
```

Create `infra/k8s/services/control/deployment.yaml`:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: control
  namespace: dougtv
  labels:
    app.kubernetes.io/name: control
    app.kubernetes.io/part-of: dougtv
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: control
  template:
    metadata:
      labels:
        app.kubernetes.io/name: control
    spec:
      terminationGracePeriodSeconds: 45
      securityContext:
        runAsNonRoot: true
        runAsUser: 1000
        runAsGroup: 1000
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: control
          image: k3d-dougtv-registry:5000/control:dev
          imagePullPolicy: IfNotPresent
          ports:
            - name: http
              containerPort: 3000
            - name: grpc
              containerPort: 50051
          envFrom:
            - secretRef:
                name: control-database
          env:
            - name: PORT
              value: '3000'
            - name: GRPC_PORT
              value: '50051'
            - name: SERVICE_VERSION
              value: 'dev'
            - name: ENVIRONMENT
              value: 'local'
            - name: OTEL_EXPORTER_OTLP_ENDPOINT
              value: 'otel-collector-opentelemetry-collector.observability.svc.cluster.local:4317'
          livenessProbe:
            httpGet:
              path: /healthz
              port: http
            initialDelaySeconds: 10
            periodSeconds: 10
            timeoutSeconds: 2
          readinessProbe:
            httpGet:
              path: /readyz
              port: http
            initialDelaySeconds: 5
            periodSeconds: 5
            # Must exceed the controller's own 1s check timeout.
            timeoutSeconds: 2
          resources:
            requests:
              cpu: 100m
              memory: 256Mi
            limits:
              memory: 768Mi
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ['ALL']
```

Create `infra/k8s/services/control/kustomization.yaml`:

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: dougtv
resources:
  - deployment.yaml
  - service.yaml
```

**Note on `runAsUser: 1000`:** unlike the Go services, `control` runs on the `node:22-alpine` base, whose `node` user is uid 1000. Confirm against the existing `services/control/Dockerfile` and match whatever `USER` it sets; a mismatch produces `CreateContainerConfigError`, the same failure class as the ws-gateway numeric-user defect.

- [ ] **Step 6: Write the ingest manifests**

Create `infra/k8s/services/ingest/service.yaml`:

```yaml
apiVersion: v1
kind: Service
metadata:
  name: ingest
  namespace: dougtv
  labels:
    app.kubernetes.io/name: ingest
spec:
  # LoadBalancer so k3s's klipper exposes 1935 on the node, which is what
  # the k3d loadbalancer container forwards the host's 1935 to. A
  # ClusterIP would be unreachable from OBS on the host.
  type: LoadBalancer
  selector:
    app.kubernetes.io/name: ingest
  ports:
    - name: rtmp
      port: 1935
      targetPort: rtmp
      protocol: TCP
    - name: http
      port: 8080
      targetPort: http
```

Create `infra/k8s/services/ingest/deployment.yaml`:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ingest
  namespace: dougtv
  labels:
    app.kubernetes.io/name: ingest
    app.kubernetes.io/part-of: dougtv
spec:
  # One replica in Phase 1a. RTMP is a long-lived stateful connection and
  # there is no session-affinity story yet; two replicas would just make
  # which pod a broadcaster reaches a coin toss.
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: ingest
  template:
    metadata:
      labels:
        app.kubernetes.io/name: ingest
    spec:
      # Longer than ws-gateway's 45s: SHUTDOWN_TIMEOUT is 60s here
      # because live broadcasts are given time to end rather than being
      # cut off. Still the single number that must stay below this one.
      terminationGracePeriodSeconds: 75
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: ingest
          image: k3d-dougtv-registry:5000/ingest:dev
          imagePullPolicy: IfNotPresent
          ports:
            - name: rtmp
              containerPort: 1935
            - name: http
              containerPort: 8080
          env:
            - name: PORT
              value: '8080'
            - name: RTMP_PORT
              value: '1935'
            - name: SHUTDOWN_TIMEOUT
              value: '60s'
            - name: DRAIN_DELAY
              value: '5s'
            - name: CONTROL_GRPC_ADDR
              value: 'control.dougtv.svc.cluster.local:50051'
            - name: CONTROL_TIMEOUT
              value: '200ms'
            - name: CONTROL_SESSION_TIMEOUT
              value: '500ms'
            - name: RTMP_IDLE_TIMEOUT
              value: '30s'
            - name: RTMP_READ_TIMEOUT
              value: '15s'
            - name: PIPELINE_BUFFER_FRAMES
              value: '256'
            - name: INGEST_NODE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: SERVICE_VERSION
              value: 'dev'
            - name: ENVIRONMENT
              value: 'local'
            - name: OTEL_EXPORTER_OTLP_ENDPOINT
              value: 'otel-collector-opentelemetry-collector.observability.svc.cluster.local:4317'
            - name: OTEL_TRACES_SAMPLER_ARG
              value: '1.0'
          livenessProbe:
            httpGet:
              path: /healthz
              port: http
            initialDelaySeconds: 2
            periodSeconds: 10
            timeoutSeconds: 2
          readinessProbe:
            httpGet:
              path: /readyz
              port: http
            initialDelaySeconds: 1
            periodSeconds: 5
            timeoutSeconds: 2
          resources:
            requests:
              cpu: 100m
              memory: 128Mi
            limits:
              memory: 512Mi
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ['ALL']
```

Create `infra/k8s/services/ingest/kustomization.yaml`:

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: dougtv
resources:
  - deployment.yaml
  - service.yaml
```

- [ ] **Step 7: Expose 1935 on the k3d loadbalancer**

In `infra/k3d/cluster.yaml`, add to `ports`:

```yaml
# RTMP. Phase 0 only ever exposed HTTP; a broadcaster on the host
# reaches the ingest Service through this mapping.
- port: 1935:1935
  nodeFilters:
    - loadbalancer
```

**This requires recreating the cluster** — k3d port mappings are fixed at creation:

```bash
make cluster-down && make cluster-up
```

- [ ] **Step 8: Extend the Makefile**

Add these targets, keeping the existing `GO_PKGS` node_modules guard intact:

```makefile
run-ingest: ## Run ingest natively against local infrastructure
	CONTROL_GRPC_ADDR=localhost:50051 go run ./services/edge/ingest/cmd/ingest

run-control: ## Run control natively against local Postgres
	DATABASE_URL=postgres://dougtv:dougtv@localhost:5432/dougtv \
	pnpm --filter @dougtv/control start

infra-up: ## Start local Postgres/Redis/NATS for native development
	docker compose -f infra/compose/docker-compose.infra.yml \
	               -f infra/compose/docker-compose.dev.yml up -d

infra-down: ## Stop local infrastructure
	docker compose -f infra/compose/docker-compose.infra.yml \
	               -f infra/compose/docker-compose.dev.yml down

migrate: ## Apply migrations to local Postgres
	DATABASE_URL=postgres://dougtv:dougtv@localhost:5432/dougtv \
	pnpm --filter @dougtv/control db:migrate

seed: ## Create a channel and print its stream key
	DATABASE_URL=postgres://dougtv:dougtv@localhost:5432/dougtv \
	pnpm --filter @dougtv/control db:seed

test-int: ## Integration tests against real infrastructure (needs Docker)
	pnpm --filter @dougtv/control test:int

deploy-control: ## Build, import and deploy control
	docker build -f services/control/Dockerfile -t $(REGISTRY)/control:dev .
	k3d image import $(REGISTRY)/control:dev -c $(CLUSTER)
	kubectl apply -k infra/k8s/base
	kubectl -n dougtv rollout status deploy/postgres --timeout=120s
	# Re-run the Job from scratch: a completed Job is immutable, so
	# `apply` over it fails rather than re-running the migration.
	kubectl -n dougtv delete job control-migrate --ignore-not-found
	kubectl apply -f infra/k8s/jobs/control-migrate.yaml
	kubectl -n dougtv wait --for=condition=complete job/control-migrate --timeout=120s
	kubectl apply -k infra/k8s/services/control
	kubectl -n dougtv rollout restart deploy/control
	kubectl -n dougtv rollout status deploy/control --timeout=120s

deploy-ingest: ## Build, import and deploy ingest
	docker build -f services/edge/ingest/Dockerfile -t $(REGISTRY)/ingest:dev .
	k3d image import $(REGISTRY)/ingest:dev -c $(CLUSTER)
	kubectl apply -k infra/k8s/services/ingest
	# The tag never changes, so `apply` alone is a no-op and the pods keep
	# running the previously imported image. Force them to re-create.
	kubectl -n dougtv rollout restart deploy/ingest
	kubectl -n dougtv rollout status deploy/ingest --timeout=120s
```

Add the new targets to the `.PHONY` line.

- [ ] **Step 9: Document the new environment variables**

In `.env.example`, replace the commented-out `control` block and add an `ingest` block:

```bash
# ---- control ----
DATABASE_URL=postgres://dougtv:dougtv@localhost:5432/dougtv
GRPC_PORT=50051

# ---- ingest ----
RTMP_PORT=1935
CONTROL_GRPC_ADDR=localhost:50051
# Stream-key validation budget. Spec §3.5: fail closed on expiry.
CONTROL_TIMEOUT=200ms
# Session bookkeeping budget. Fails open — a lost row must not end a stream.
CONTROL_SESSION_TIMEOUT=500ms
# Closes a connection that authenticated but never published.
RTMP_IDLE_TIMEOUT=30s
# Closes a publisher that stopped sending.
RTMP_READ_TIMEOUT=15s
# Capacity of the bounded buffer between the read loop and the sink.
# On full: drop frames until the next keyframe.
PIPELINE_BUFFER_FRAMES=256
```

- [ ] **Step 10: Deploy and verify in the cluster**

```bash
make cluster-up
make deploy-control
make deploy-ingest
kubectl -n dougtv get pods
kubectl -n dougtv get svc ingest
```

Expected: `control`, `postgres` and `ingest` pods are `Running` and ready, and the `ingest` Service has an external IP on 1935.

- [ ] **Step 11: Commit**

```bash
git add services/edge/ingest/Dockerfile infra Makefile .env.example
git commit -m "feat(infra): deploy control and ingest, expose RTMP on 1935"
```

---

### Task 20: The end-to-end publish test, and CI

**Files:**

- Create: `scripts/stream-test.sh`
- Modify: `Makefile`
- Modify: `.github/workflows/ci.yml`
- Modify: `.github/workflows/deploy-smoke.yml`

**Interfaces:**

- Consumes: everything.
- Produces: `make stream-test` — the Phase 1a exit criterion as an executable assertion.

- [ ] **Step 1: Write the end-to-end script**

Create `scripts/stream-test.sh`:

```bash
#!/usr/bin/env bash
#
# Phase 1a exit criterion, as an assertion.
#
# Publishes a synthetic stream to a running ingest with ffmpeg, then
# checks that:
#   1. a valid key is accepted and a session row is opened;
#   2. the session row is closed with a reason when publishing stops;
#   3. an invalid key is rejected;
#   4. the frame-drop counter is reachable.
#
# Assumes control and ingest are already running and reachable. Run it
# with `make stream-test`, which starts them.
set -euo pipefail

RTMP_URL="${RTMP_URL:-rtmp://localhost:1935/live}"
INGEST_METRICS="${INGEST_METRICS:-http://localhost:8080}"
DATABASE_URL="${DATABASE_URL:-postgres://dougtv:dougtv@localhost:5432/dougtv}"
STREAM_KEY="${STREAM_KEY:?STREAM_KEY must be set — run \`make seed\` and export it}"
DURATION="${DURATION:-8}"

# Prefer a local psql. The docker fallback uses --network host, which does
# not reach the host's Postgres on macOS, so it is the second choice rather
# than the only one.
if command -v psql >/dev/null 2>&1; then
  psql_q() { psql "$DATABASE_URL" -tAc "$1"; }
else
  psql_q() {
    docker run --rm --network host -e PGPASSWORD=dougtv postgres:16-alpine \
      psql "$DATABASE_URL" -tAc "$1"
  }
fi

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

echo "==> ingest is up?"
curl -fsS "$INGEST_METRICS/healthz" >/dev/null || fail "ingest /healthz did not answer"

echo "==> publishing ${DURATION}s of test video to $RTMP_URL"
ffmpeg -hide_banner -loglevel error \
  -re -f lavfi -i "testsrc=size=1280x720:rate=30" \
  -f lavfi -i "sine=frequency=440" \
  -t "$DURATION" \
  -c:v libx264 -preset ultrafast -tune zerolatency -g 60 \
  -c:a aac -b:a 128k \
  -f flv "$RTMP_URL/$STREAM_KEY"

echo "==> a session row was opened"
sessions=$(psql_q "SELECT count(*) FROM stream_session.sessions")
[ "$sessions" -ge 1 ] || fail "no session rows; expected at least 1"

echo "==> the session was closed with a reason"
open_rows=$(psql_q "SELECT count(*) FROM stream_session.sessions WHERE ended_at IS NULL")
[ "$open_rows" -eq 0 ] || fail "$open_rows session(s) left open after the publisher disconnected"

reason=$(psql_q "SELECT end_reason FROM stream_session.sessions ORDER BY started_at DESC LIMIT 1")
[ -n "$reason" ] || fail "the most recent session has no end_reason"
echo "    end_reason = $reason"

echo "==> an invalid key is rejected"
if ffmpeg -hide_banner -loglevel error \
     -f lavfi -i "testsrc=size=320x240:rate=15" -t 2 \
     -c:v libx264 -preset ultrafast \
     -f flv "$RTMP_URL/dtv_definitely_not_a_real_key" 2>/dev/null; then
  fail "an invalid stream key was accepted — validation must fail closed"
fi

before=$sessions
after=$(psql_q "SELECT count(*) FROM stream_session.sessions")
[ "$after" -eq "$before" ] || fail "a rejected publish created a session row"

echo
echo "PASS: publish accepted, session recorded and closed, bad key refused"
```

Make it executable:

```bash
chmod +x scripts/stream-test.sh
```

- [ ] **Step 2: Add the Makefile target**

```makefile
stream-test: ## Publish with ffmpeg and assert the session was recorded
	./scripts/stream-test.sh
```

- [ ] **Step 3: Run it locally**

```bash
make infra-up
make migrate
export STREAM_KEY=$(make -s seed | awk '/key/ {print $$3}')
make run-control &
make run-ingest &
sleep 3
make stream-test
```

Expected: `PASS: publish accepted, session recorded and closed, bad key refused`.

If the publish hangs at roughly ninety seconds on a longer `DURATION`, the acknowledgement window is not being sent — revisit Task 13.

- [ ] **Step 4: Add integration tests to CI**

In `.github/workflows/ci.yml`, add a job. GitHub's `ubuntu-latest` runners have Docker, which is what testcontainers needs:

```yaml
integration:
  name: Integration tests
  runs-on: ubuntu-latest
  steps:
    - uses: actions/checkout@v4
    - uses: pnpm/action-setup@v4
      with:
        version: 9.15.0
    - uses: actions/setup-node@v4
      with:
        node-version: 22
        cache: pnpm
    - run: pnpm install --frozen-lockfile
    - run: pnpm --filter @dougtv/proto build
    # Real Postgres via testcontainers: the schema-boundary guard and
    # the gRPC surface are only meaningful against the real thing.
    - run: pnpm --filter @dougtv/control test:int
```

Also add `ingest` to whichever job builds images, mirroring the ws-gateway step:

```yaml
- name: Build ingest image
  run: docker build -f services/edge/ingest/Dockerfile -t ingest:ci .
```

- [ ] **Step 5: Extend the smoke workflow**

In `.github/workflows/deploy-smoke.yml`, after the existing ws-gateway deploy and trace assertion, add:

```yaml
- name: Deploy control and ingest
  run: |
    make deploy-control
    make deploy-ingest

- name: Seed a channel
  id: seed
  run: |
    kubectl -n dougtv delete job control-seed --ignore-not-found
    kubectl -n dougtv run control-seed \
      --image=k3d-dougtv-registry:5000/control:dev \
      --restart=Never --attach --rm --quiet \
      --env="DATABASE_URL=postgres://dougtv:dougtv@postgres.dougtv.svc.cluster.local:5432/dougtv" \
      --command -- node dist/cli/seed.js smoke smoke > seed.txt
    echo "key=$(awk '/key/ {print $3}' seed.txt)" >> "$GITHUB_OUTPUT"

- name: Install ffmpeg
  run: sudo apt-get update && sudo apt-get install -y ffmpeg

- name: Publish and assert the session was recorded
  env:
    STREAM_KEY: ${{ steps.seed.outputs.key }}
  run: |
    kubectl -n dougtv port-forward svc/ingest 1935:1935 8080:8080 &
    kubectl -n dougtv port-forward svc/postgres 5432:5432 &
    sleep 5
    ./scripts/stream-test.sh

- name: Assert an ingest trace reached Tempo
  run: |
    # Tempo's query API is on 3200. 3100 is Loki's port.
    ./infra/observability/smoke-trace.sh ingest
```

**Check `smoke-trace.sh` before writing that last step** — if it hardcodes `ws-gateway` rather than taking a service name argument, parameterise it and keep the existing call site working by defaulting to `ws-gateway`.

- [ ] **Step 6: Push and watch CI**

```bash
git add scripts Makefile .github infra
git commit -m "ci: integration tests and an end-to-end RTMP publish assertion"
git push
gh run watch
```

Expected: both workflows green. Do not claim CI passes until `gh run watch` says so — a push is not a pass.

---

### Task 21: Record what Phase 1a measured

**Files:**

- Create: `docs/phase-1a-results.md`
- Modify: `CLAUDE.md`
- Modify: `README.md`

**Interfaces:**

- Consumes: everything.
- Produces: the written record that lets Phase 1b start from evidence.

- [ ] **Step 1: Measure the control hop**

With everything running, publish for sixty seconds and read the histogram:

```bash
DURATION=60 make stream-test
kubectl -n dougtv port-forward svc/control 3000:3000 &
# Or query Prometheus directly for the p50/p99:
#   histogram_quantile(0.99,
#     sum by (le, method) (rate(ingest_control_call_duration_seconds_bucket[5m])))
```

Record the observed p50 and p99 for `ValidateStreamKey` against the 200 ms budget.

- [ ] **Step 2: Measure the drop policy under a stalled consumer**

Temporarily set `PIPELINE_BUFFER_FRAMES=8` and publish at 1080p30. Record `ingest_frames_dropped_total` and how the log reads when it enters and leaves the dropping state. Restore the default afterwards.

- [ ] **Step 3: Write the results document**

Create `docs/phase-1a-results.md` with these sections, filled from the two measurements above:

```markdown
# Phase 1a Results

**Date:**
**Exit criterion:** OBS publishes and holds a stable session; a wrong key
is rejected in under 200 ms with the rejection metered and logged; the
drop counter is observable under a deliberately stalled consumer.

## What was measured

| Measurement                                           | Value | Budget | Verdict |
| ----------------------------------------------------- | ----- | ------ | ------- |
| `ValidateStreamKey` p50                               |       | —      |         |
| `ValidateStreamKey` p99                               |       | 200 ms |         |
| Time to reject an invalid key                         |       | 200 ms |         |
| Frames dropped at `PIPELINE_BUFFER_FRAMES=8`, 1080p30 |       | —      |         |
| Frames dropped at the default 256                     |       | —      |         |

## Encoders verified

| Encoder | Version | Result |
| ------- | ------- | ------ |
| OBS     |         |        |
| ffmpeg  |         |        |

## What broke first

## What surprised me

## What Phase 1b should know
```

Fill in every row. An empty table is worse than no table.

- [ ] **Step 4: Update `CLAUDE.md`**

- Mark Phase 1a done in the phase table, and note that Phase 1 is two plans.
- Add to the conventions section: migrations run as a Kubernetes Job, never an init container; stream keys are SHA-256 not argon2, and why; the RTMP acknowledgement window is load-bearing.
- Add the new commands (`make run-ingest`, `make migrate`, `make seed`, `make stream-test`, `make test-int`).
- Record that `services/control` now initialises OpenTelemetry, which it did not before.

- [ ] **Step 5: Update `README.md`** with the local broadcast quickstart: `make infra-up`, `make migrate`, `make seed`, run both services, point OBS at `rtmp://localhost:1935/live` with the printed key.

- [ ] **Step 6: Commit**

```bash
git add docs CLAUDE.md README.md
git commit -m "docs: Phase 1a results and updated project guidance"
```

---

## Definition of done for Phase 1a

Every box below is checked by running something, not by reading code.

- [ ] `make lint` passes, including the `boundaries` rule on `services/control`.
- [ ] `make test` passes with `-race`, without Docker running.
- [ ] `make test-int` passes against real Postgres.
- [ ] `make stream-test` passes locally.
- [ ] Both GitHub workflows are green on `main`, confirmed with `gh run watch`.
- [ ] OBS publishes to `rtmp://localhost:1935/live` and holds a session for at least five minutes without stalling — the acknowledgement-window check.
- [ ] A wrong key is refused, the refusal appears in `ingest_publish_rejected_total{reason="invalid_key"}`, and no session row is created.
- [ ] `control` being stopped mid-publish does not end the live stream, and a new publish while it is down is refused.
- [ ] An `ingest` trace with a child span for the `control` gRPC call is queryable in Tempo.
- [ ] `docs/phase-1a-results.md` has no empty table cells.
