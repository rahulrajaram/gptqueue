import { fileURLToPath } from "node:url";
import { defineConfig, mergeConfig } from "vitest/config";
import base from "./vitest.config.js";

// Run the existing delivery assertions against the JS and Lua shipped together.
export default mergeConfig(base, defineConfig({
  resolve: {
    alias: [{
      find: /^\.\.\/src\//u,
      replacement: fileURLToPath(new URL("./dist/", import.meta.url)),
    }],
  },
}));
