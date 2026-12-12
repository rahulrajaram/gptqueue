import { accessSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { defineConfig } from "vitest/config";
import base from "./vitest.config.js";

const suites = ["tests/send-correlation.test.ts", "tests/watchdog-push.test.ts", "tests/dlq-notice.test.ts"];
// Vitest otherwise silently runs the remaining suites when one is missing.
for (const suite of suites) accessSync(new URL(suite, import.meta.url));

// Run the existing delivery assertions against the JS and Lua shipped together.
export default defineConfig({
  ...base,
  test: { ...base.test, include: suites },
  resolve: {
    alias: [{
      find: /^\.\.\/src\//u,
      replacement: fileURLToPath(new URL("./dist/", import.meta.url)),
    }],
  },
});
