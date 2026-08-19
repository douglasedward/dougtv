# syntax=docker/dockerfile:1
FROM node:22-alpine AS base
# `pnpm add -g` refuses to install unless its global bin dir is on PATH.
ENV PNPM_HOME=/usr/local/bin
RUN corepack enable

FROM base AS pruner
WORKDIR /app
# Copied before the global install so corepack resolves the pnpm pinned in
# the root package.json rather than downloading whatever is newest.
COPY . .
# Pinned to the version the lockfile resolves; `prune` output is
# turbo-major-specific.
RUN pnpm add -g turbo@2.9.9
RUN turbo prune --scope=@dougtv/web --docker

FROM base AS builder
WORKDIR /app
COPY --from=pruner /app/out/json/ .
RUN pnpm install --frozen-lockfile
COPY --from=pruner /app/out/full/ .
RUN pnpm exec turbo build --filter=@dougtv/web

FROM node:22-alpine AS runner
WORKDIR /app
ENV NODE_ENV=production
COPY --from=builder --chown=node:node /app/apps/web/.next/standalone ./
COPY --from=builder --chown=node:node /app/apps/web/.next/static ./apps/web/.next/static
USER node
EXPOSE 3000
CMD ["node", "apps/web/server.js"]
