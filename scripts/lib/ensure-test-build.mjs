import { execFileSync, spawn, spawnSync } from "node:child_process";
import { closeSync, mkdirSync, openSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { createHash, randomUUID } from "node:crypto";
import { join, resolve } from "node:path";
import { digestSourceTree } from "./build-provenance.mjs";

const RUN_ID = process.env.GPTQUEUE_TEST_RUN_ID ??= randomUUID();

const FLOCK_HELPER = "import fcntl; fcntl.flock(3, fcntl.LOCK_EX)";

async function acquireBuildLock(fd, lockPath) {
  const helper = spawn("python3", ["-c", FLOCK_HELPER], { stdio: ["ignore", "ignore", "inherit", fd], timeout: 180_000 });
  await new Promise((resolve, reject) => {
    helper.once("error", (error) => reject(new Error(`Could not start the Python fcntl lock helper for ${lockPath}: ${error.message}`)));
    helper.once("close", (code, signal) => code === 0
      ? resolve()
      : reject(new Error(`Timed out or failed acquiring the shared test build lock at ${lockPath} (code=${code}, signal=${signal})`)));
  });
}

async function withBuildLock(lockPath, action, lockFd) {
  try {
    await acquireBuildLock(lockFd, lockPath);
    return await action();
  } finally {
    // The Python helper and this process share the same open-file description.
    // The fd remains locked here and is also inherited by the build subprocess.
    // Closing our copy releases the lock only after build descendants close theirs.
    closeSync(lockFd);
  }
}

function openBuildLock(lockPath) {
  mkdirSync(join(lockPath, ".."), { recursive: true });
  return openSync(lockPath, "a");
}

function inputsDigest(root) {
  const paths = ["package.json", "package-lock.json", "tsconfig.json", "scripts/write-build-manifest.mjs", "scripts/lib/build-provenance.mjs", "node_modules/typescript/package.json"];
  const digest = createHash("sha256");
  for (const path of paths) digest.update(path).update("\0").update(readFileSync(join(root, path))).update("\n");
  return digest.digest("hex");
}

function distDigest(root) {
  const base = join(root, "dist");
  const entries = [];
  const visit = (dir) => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const path = join(dir, entry.name);
      if (entry.name === ".test-build.lock" || entry.name === ".test-build.flock") continue;
      if (entry.isDirectory()) visit(path);
      else if (entry.name !== "build-manifest.json" && entry.name !== ".test-build-run.json") {
        entries.push([path.slice(base.length + 1), readFileSync(path)]);
      }
    }
  };
  visit(base);
  entries.sort(([a], [b]) => a.localeCompare(b));
  const digest = createHash("sha256");
  for (const [path, bytes] of entries) digest.update(path).update("\0").update(bytes).update("\n");
  return digest.digest("hex");
}

/** Verify the same HEAD/source provenance contract used by release creation. */
export function testBuildIsFresh(rootDir) {
  const root = resolve(rootDir);
  try {
    const manifest = JSON.parse(readFileSync(join(root, "dist/build-manifest.json"), "utf8"));
    let head = null;
    try { head = execFileSync("git", ["-C", root, "rev-parse", "HEAD"], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }).trim() || null; }
    catch { /* source archives are supported and record gitHead: null */ }
    if (manifest.gitHead !== head || manifest.sourceDigest !== digestSourceTree(join(root, "src"))) return false;
    const luaSource = join(root, "src/mcp-server/lua");
    const luaDist = join(root, "dist/mcp-server/lua");
    const luaNames = readdirSync(luaSource).filter((name) => name.endsWith(".lua"));
    return luaNames.every((name) => readFileSync(join(luaSource, name)).equals(readFileSync(join(luaDist, name))));
  } catch { return false; }
}

/** Ensure one verified dist build per unchanged source revision across workers. */
export async function ensureTestBuild(rootDir, { runBuild } = {}) {
  const root = resolve(rootDir);
  mkdirSync(join(root, "dist"), { recursive: true });
  const lock = join(root, "dist/.test-build.flock");
  const stampPath = join(root, "dist/.test-build-run.json");
  const currentInputs = inputsDigest(root);
  const cachedStampMatches = () => {
    const stamp = JSON.parse(readFileSync(stampPath, "utf8"));
    return stamp.runId === RUN_ID && stamp.inputsDigest === currentInputs && testBuildIsFresh(root);
  };
  const currentBuild = () => {
    if (!cachedStampMatches()) return null;
    const stamp = JSON.parse(readFileSync(stampPath, "utf8"));
    return stamp.distDigest === distDigest(root) ? { built: false } : null;
  };
  try { const cached = currentBuild(); if (cached) return cached; } catch { /* no run-local build yet */ }
  const lockFd = openBuildLock(lock);
  return await withBuildLock(lock, async () => {
    // Another process may have completed between our initial check and lock.
    try { const cached = currentBuild(); if (cached) return cached; } catch { /* no run-local build yet */ }
    if (runBuild) await runBuild(root, lockFd);
    else {
      const result = spawnSync("npm", ["run", "build"], { cwd: root, stdio: ["inherit", "inherit", "inherit", lockFd] });
      if (result.error) throw result.error;
      if (result.status !== 0) throw new Error(`npm run build exited with status ${result.status}`);
    }
    if (!testBuildIsFresh(root)) throw new Error(`Build completed but dist is not fresh for HEAD and current src in ${root}`);
    const stamp = { runId: RUN_ID, inputsDigest: currentInputs, distDigest: distDigest(root) };
    writeFileSync(stampPath, `${JSON.stringify(stamp)}\n`);
    return { built: true };
  }, lockFd);
}
