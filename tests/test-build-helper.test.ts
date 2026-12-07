import { afterEach, describe, expect, it } from "vitest";
import { cpSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { spawn } from "node:child_process";
import { readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
// @ts-expect-error untyped local ESM tooling modules
import { ensureTestBuild } from "../scripts/lib/ensure-test-build.mjs";
// @ts-expect-error untyped local ESM tooling modules
import { writeBuildManifest } from "../scripts/lib/build-provenance.mjs";

const roots: string[] = [];
afterEach(() => { for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true }); });

const workerCode = `
import { appendFileSync, cpSync, writeFileSync } from "node:fs";
import { spawn } from "node:child_process";
import { join } from "node:path";
const { ensureTestBuild } = await import(process.env.GPTQUEUE_ENSURE_HELPER);
const { writeBuildManifest } = await import(process.env.GPTQUEUE_MANIFEST_HELPER);
await ensureTestBuild(process.env.GPTQUEUE_FIXTURE_ROOT, { runBuild: async (root, lockFd) => {
  appendFileSync(process.env.GPTQUEUE_EVENT_LOG, "start\\n");
  if (process.env.GPTQUEUE_FAKE_MODE === "crash") {
    appendFileSync(join(root, "dist/.test-build.flock"), "partial owner record");
    const holderCode = 'const fs=require("node:fs"); process.stdout.write("CHILD_HOLDS_LOCK"); setTimeout(() => { fs.appendFileSync(process.env.GPTQUEUE_EVENT_LOG, "child-end"+String.fromCharCode(10)); }, 650);';
    const holder = spawn(process.execPath, ["-e", holderCode], {
      env: process.env, stdio: ["ignore", "pipe", "inherit", lockFd],
    });
    await new Promise(resolve => holder.stdout.on("data", chunk => { if (chunk.toString().includes("CHILD_HOLDS_LOCK")) resolve(); }));
    process.stdout.write("CALLBACK\\n");
    await new Promise(resolve => holder.on("close", resolve));
  }
  await new Promise(resolve => setTimeout(resolve, 120));
  writeFileSync(join(root, "dist/main.js"), "built\\n");
  cpSync(join(root, "src/mcp-server/lua/test.lua"), join(root, "dist/mcp-server/lua/test.lua"));
  writeBuildManifest(root);
  appendFileSync(process.env.GPTQUEUE_EVENT_LOG, "end\\n");
} });
`;

function fixture(): string {
  const root = mkdtempSync(join(tmpdir(), "gptq-build-helper-"));
  roots.push(root);
  for (const dir of ["src/mcp-server/lua", "dist/mcp-server/lua", "scripts/lib", "node_modules/typescript"]) mkdirSync(join(root, dir), { recursive: true });
  for (const file of ["package.json", "package-lock.json", "tsconfig.json", "scripts/write-build-manifest.mjs", "scripts/lib/build-provenance.mjs", "node_modules/typescript/package.json"]) {
    const target = join(root, file);
    mkdirSync(join(target, ".."), { recursive: true });
    writeFileSync(target, file === "package.json" ? "{}\n" : `fixture:${file}\n`);
  }
  writeFileSync(join(root, "src/index.ts"), "export const value = 1;\n");
  writeFileSync(join(root, "src/mcp-server/lua/test.lua"), "return true\n");
  return root;
}

async function fakeBuild(root: string, pause = 0): Promise<void> {
  if (pause) await new Promise((done) => setTimeout(done, pause));
  writeFileSync(join(root, "dist/main.js"), "built\n");
  cpSync(join(root, "src/mcp-server/lua/test.lua"), join(root, "dist/mcp-server/lua/test.lua"));
  writeBuildManifest(root);
}

function startWorker(root: string, eventLog: string, mode = "normal") {
  const helper = join(import.meta.dirname, "../scripts/lib/ensure-test-build.mjs");
  const manifest = join(import.meta.dirname, "../scripts/lib/build-provenance.mjs");
  return spawn(process.execPath, ["--input-type=module", "-e", workerCode], {
    cwd: process.cwd(),
    env: {
      ...process.env,
      GPTQUEUE_TEST_RUN_ID: "multi-process-lock-regression",
      GPTQUEUE_ENSURE_HELPER: helper,
      GPTQUEUE_MANIFEST_HELPER: manifest,
      GPTQUEUE_FIXTURE_ROOT: root,
      GPTQUEUE_EVENT_LOG: eventLog,
      GPTQUEUE_FAKE_MODE: mode,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
}

function outputContains(child: ReturnType<typeof startWorker>, marker: string): Promise<void> {
  return new Promise((resolve, reject) => {
    let output = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.stdout.on("data", (chunk) => {
      output += chunk;
      if (output.includes(marker)) resolve();
    });
    child.once("close", (code, signal) => reject(new Error(`worker exited before ${marker} (code=${code}, signal=${signal}): ${output}\n${stderr}`)));
    child.once("error", reject);
  });
}

function workerExit(child: ReturnType<typeof startWorker>): Promise<{ code: number | null; signal: NodeJS.Signals | null }> {
  return new Promise((resolve, reject) => {
    child.once("close", (code, signal) => resolve({ code, signal }));
    child.once("error", reject);
  });
}

describe("shared test build helper", () => {
  it("shares one verified build across consumers and invalidates after source changes", async () => {
    const root = fixture(); let builds = 0;
    const build = async (path: string) => { builds += 1; await fakeBuild(path); };
    expect(await ensureTestBuild(root, { runBuild: build })).toEqual({ built: true });
    expect(await ensureTestBuild(root, { runBuild: build })).toEqual({ built: false });
    expect(builds).toBe(1);
    writeFileSync(join(root, "dist/main.js"), "stale artifact\n");
    expect(await ensureTestBuild(root, { runBuild: build })).toEqual({ built: true });
    expect(builds).toBe(2);
    writeFileSync(join(root, "src/index.ts"), "export const value = 2;\n");
    expect(await ensureTestBuild(root, { runBuild: build })).toEqual({ built: true });
    expect(builds).toBe(3);
  });

  it("does not cache a failed build and serializes concurrent callers", async () => {
    const failedRoot = fixture(); let attempts = 0;
    await expect(ensureTestBuild(failedRoot, { runBuild: async () => { attempts += 1; throw new Error("injected build failure"); } })).rejects.toThrow("injected build failure");
    expect(await ensureTestBuild(failedRoot, { runBuild: async (path: string) => { attempts += 1; await fakeBuild(path); } })).toEqual({ built: true });
    expect(attempts).toBe(2);

    const concurrentRoot = fixture(); let builds = 0;
    const build = async (path: string) => { builds += 1; await fakeBuild(path, 120); };
    const results: Array<{ built: boolean }> = await Promise.all(Array.from({ length: 4 }, () => ensureTestBuild(concurrentRoot, { runBuild: build })));
    expect(results.filter((result) => result.built)).toHaveLength(1);
    expect(builds).toBe(1);

  });

  it("serializes separate processes and recovers after a holder dies with partial lock metadata", async () => {
    const root = fixture();
    const log = join(root, "events.log");
    writeFileSync(log, "");
    const first = startWorker(root, log);
    const second = startWorker(root, log);
    const results = await Promise.all([workerExit(first), workerExit(second)]);
    expect(results).toEqual([{ code: 0, signal: null }, { code: 0, signal: null }]);
    const rows = (await readFile(log, "utf8")).trim().split("\n");
    let active = 0;
    let maximumActive = 0;
    for (const row of rows) {
      active += row === "start" ? 1 : -1;
      maximumActive = Math.max(maximumActive, active);
    }
    expect(rows).toEqual(["start", "end"]);
    expect(maximumActive).toBe(1);

    const crashedRoot = fixture();
    const crashedLog = join(crashedRoot, "events.log");
    writeFileSync(crashedLog, "");
    const holder = startWorker(crashedRoot, crashedLog, "crash");
    const holderExit = workerExit(holder);
    await outputContains(holder, "CALLBACK");
    holder.kill("SIGKILL");
    expect(await holderExit).toMatchObject({ code: null, signal: "SIGKILL" });
    const recovering = startWorker(crashedRoot, crashedLog);
    expect(await workerExit(recovering)).toEqual({ code: 0, signal: null });
    expect(await readFile(join(crashedRoot, "dist/.test-build.flock"), "utf8")).toContain("partial owner record");
    expect((await readFile(crashedLog, "utf8")).trim().split("\n")).toEqual(["start", "child-end", "start", "end"]);
  });
});
