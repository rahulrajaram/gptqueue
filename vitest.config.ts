import { defineConfig } from "vitest/config";
import { randomUUID } from "node:crypto";
// @ts-expect-error untyped local ESM tooling module
import { validateTestTempDir } from "./scripts/lib/test-temp-preflight.mjs";

// Vitest evaluates config before globalSetup, so reject unsafe TMPDIR values
// before Redis startup and worker/temp-directory setup can incur their cost.
validateTestTempDir();
process.env.GPTQUEUE_TEST_RUN_ID ??= randomUUID();

// Redis: every run gets its own private, socket-only redis-server from
// tests/helpers/global-setup.ts (scripts/lib/owned-redis.mjs). It replaces any
// inherited REDIS_URL before workers start; tests read it only through
// tests/helpers/test-redis.ts, which refuses every TCP URL.

// Hermetic worker mode: GPTQUEUE_WORKER=1 (exported by headless-worker
// wrappers) or CLAUDE_CODE_ENTRYPOINT=sdk-cli (a `claude -p` caller) would put
// every child a test spawns with the inherited env into headless worker mode
// (src/claude/worker-mode.ts), silently skipping registration and hook work.
// Drop both before any worker or child inherits them; the worker-mode tests
// set them explicitly.
delete process.env.GPTQUEUE_WORKER;
delete process.env.CLAUDE_CODE_ENTRYPOINT;
// A fixed registered-shell role name in the ambient env would silently pin
// every spawned shell to one mailbox (and break tests via AGENT_NAME_HELD).
delete process.env.GPTQ_AGENT_NAME;

export default defineConfig({
  test: {
    include: ["tests/**/*.test.ts"],
    globalSetup: ["./tests/helpers/global-setup.ts"],
    testTimeout: 15_000,
    hookTimeout: 10_000,
    fileParallelism: false,
  },
});
