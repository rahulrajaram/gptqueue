/**
 * CLI entrypoint for `bin/gptqueue-agy-hook`.
 * Keeps imports minimal (no `@modelcontextprotocol/sdk` or `express`) for fast per-turn execution.
 */
import { readFileSync } from "node:fs";
import { AGY_CLI_EVENTS, hookBinDir, runAgyHook } from "./hook.js";

let stdin = "";
try {
  stdin = readFileSync(0, "utf8");
} catch {
  // empty stdin
}

const argv = process.argv.slice(2);
const { stdout, exitCode } = await runAgyHook(argv, stdin, hookBinDir(process.argv[1] ?? "."));
if (exitCode === 2) {
  process.stderr.write(
    `usage: gptqueue-agy-hook [${AGY_CLI_EVENTS.join("|")}]\n  Reads Antigravity CLI hook JSON from stdin.\n`,
  );
} else if (stdout) {
  process.stdout.write(`${stdout}\n`);
}
process.exitCode = exitCode;
