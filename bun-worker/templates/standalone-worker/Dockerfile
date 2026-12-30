FROM oven/bun:1 AS base
WORKDIR /app
COPY package.json bun.lock* ./
RUN bun install --frozen-lockfile || bun install
COPY src ./src
EXPOSE 8080
# SIGTERM is handled in src/index.ts (drain deadline 30s) — give the
# orchestrator a grace period longer than that.
ENTRYPOINT ["bun", "run", "src/index.ts"]
