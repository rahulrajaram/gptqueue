import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { listenRelay } from "../src/transports/relay-listener.js";

const fixture = () => {
  const dir = mkdtempSync(join(tmpdir(), "gq-relay-"));
  const path = join(dir, "router.sock");
  const server = createServer(socket => socket.destroy());
  return { path, server, close: () => {
    if (server.listening) server.close();
    rmSync(dir, { recursive: true, force: true });
  } };
};

it("rebinds after a killed listener and removes the socket on close", async () => {
  const { path, server, close } = fixture();
  const child = spawn(process.execPath, ["-e",
    'require("node:net").createServer().listen(process.argv[1], () => console.log("ready"))', path]);
  try {
    await once(child.stdout, "data", { signal: AbortSignal.timeout(4000) });
    const exited = once(child, "exit");
    child.kill("SIGKILL");
    await exited;
    expect(existsSync(path)).toBe(true);
    await listenRelay(server, path);
    expect(server.listening).toBe(true);
    server.close();
    await once(server, "close");
    expect(existsSync(path)).toBe(false);
  } finally { if (child.exitCode === null && !child.signalCode) child.kill(); close(); }
});

it("leaves a live listener and ordinary files alone", async () => {
  const { path, server, close } = fixture();
  try {
    await listenRelay(server, path);
    await expect(listenRelay(createServer(), path)).rejects.toMatchObject({ code: "EADDRINUSE" });
    expect(existsSync(path)).toBe(true);
    const file = path + ".txt";
    writeFileSync(file, "keep");
    await expect(listenRelay(createServer(), file)).rejects.toThrow();
    expect(readFileSync(file, "utf8")).toBe("keep");
  } finally { close(); }
});
