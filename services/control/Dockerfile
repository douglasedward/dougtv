# syntax=docker/dockerfile:1
FROM node:22-alpine AS base
RUN corepack enable
WORKDIR /app

FROM base AS builder
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml .npmrc ./
COPY packages ./packages
COPY services/control ./services/control
RUN pnpm install --frozen-lockfile
RUN pnpm --filter @dougtv/control build
# pnpm 9's `deploy` already writes a self-contained /out of real
# directories, which is the behaviour pnpm 10 later gated behind --legacy
# (that flag does not exist here). Copying the service's own node_modules
# instead would ship symlinks into a store the image never receives.
RUN pnpm --filter @dougtv/control deploy --prod /out

FROM node:22-alpine AS runner
WORKDIR /app
ENV NODE_ENV=production
COPY --from=builder --chown=node:node /out/node_modules ./node_modules
COPY --from=builder --chown=node:node /out/dist ./dist
# The SQL migrations, at the path dist/cli/migrate.js resolves
# (dist/cli/../../drizzle). Without them the control-migrate Job fails
# with "Can't find meta/_journal.json" on every attempt — which it did,
# unnoticed, from Phase 1a until 1b Task 18.
COPY --from=builder --chown=node:node /app/services/control/drizzle ./drizzle
# Numeric, not `node`: with runAsNonRoot the kubelet must verify the user
# is non-root before starting the container and cannot resolve a name
# from the image's /etc/passwd. 1000 is the node user's uid in
# node:22-alpine. Same defect class as ws-gateway's in Phase 0.
USER 1000:1000
EXPOSE 3000
CMD ["node", "dist/main"]
