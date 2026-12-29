/**
 * Linux-only restart qualification. No native login, user daemon or models.
 * Run after npm run build with Node 24. Each simulated Hub is a separate
 * executable process with a distinct listener, private record and test key.
 */
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { chmodSync, copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { startOwnedRedis } from "./lib/owned-redis.mjs";
import { checkHubInbox, hubConfig, nativeHub, HubDrift } from "../dist/agy/hub-watcher.js";
import { readProcess } from "../dist/claude/session-record.js";
import { RedisClient } from "../dist/mcp-server/redis-client.js";
import { sendMessage } from "../dist/mcp-server/tools/send-message.js";
import { SESSION_KEYS } from "../dist/core/keys.js";

const home = mkdtempSync(join(tmpdir(), "gptq-test-hub-"));
const serverDir = join(home, ".antigravity-hub-server/bin/2.38.0-x64");
const server = join(serverDir, "language_server");
const dir = join(home, ".gemini/antigravity/daemon");
const daemon = "ls_a10.json";
const file = join(dir, daemon);
const id = randomUUID();
const mailbox = "test-hub-" + id;
const children = new Set<ChildProcess>();
const syntheticServer = `
const fs = require("node:fs");
const key = require("node:crypto").randomUUID();
const http = require("node:http").createServer(async (req,res) => {
  if (req.headers["x-antigravity-csrf-token"] !== key) {
    res.writeHead(401).end(); return;
  }
  let body="";
  for await(const part of req) body+=part;
  const id = JSON.parse(body).conversationId;
  if(id !== process.argv[1]) {res.writeHead(404).end();return;}
  if(req.url === "/wake"){
    fs.appendFileSync("receipts",process.pid+"\\n");
    res.end(JSON.stringify({response:{}}));
  }else{
    res.end(JSON.stringify({id,metadata:{rootConversationId:id},state:{runState:"RUN_STATE_IDLE"}}));
  }
});
http.listen(0,"127.0.0.1",()=>{
  const httpPort=http.address().port;
  fs.writeFileSync(process.argv[2],JSON.stringify({pid:process.pid,lsVersion:"2.38.0",httpPort,csrfToken:key}),{mode:0o600});
  process.send(httpPort);
});`;
const syntheticCli = `
if(process.argv[2]!=="send-message" || process.env.ANTIGRAVITY_CONVERSATION_ID) process.exit(2);
fetch("http://"+process.env.ANTIGRAVITY_LS_ADDRESS+"/wake",{
  method:"POST",redirect:"error",headers:{"x-antigravity-csrf-token":process.env.ANTIGRAVITY_CSRF_TOKEN},
  body:JSON.stringify({conversationId:process.argv[4]})
}).then(r=>r.text()).then(t=>console.log(t));`;

async function start() {
  const child = spawn(server, ["-e", syntheticServer, id, file], {
    cwd: home, env: { HOME: home }, stdio: ["ignore", "ignore", "ignore", "ipc"],
  });
  children.add(child);
  const [port] = await once(child, "message", { signal: AbortSignal.timeout(5000) });
  const pid = child.pid!;
  return { pid, port: Number(port), start: readProcess(pid)!.start, child };
}

async function stop(child: ChildProcess) {
  if (child.exitCode === null && child.signalCode === null) {
    const done = once(child, "exit");
    child.kill("SIGKILL");
    await done;
  }
  children.delete(child);
}

async function verify() {
  const owned = await startOwnedRedis({ root: home, reap: false });
  const owner = new RedisClient(null, owned.url);
  const peer = new RedisClient(null, owned.url);
  try {
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    mkdirSync(serverDir, { recursive: true, mode: 0o700 });
    // A separate executable path makes the /proc/PID/exe test real.
    copyFileSync(process.execPath, server);
    chmodSync(server, 0o700);
    writeFileSync(join(home, "agentapi"), syntheticCli, { mode: 0o600 });
    const a = await start();
    await owner.register("both", mailbox);
    await peer.register("both", "peer-" + id);
    const redis = owner.adapterConnection;
    const { registered_at } = JSON.parse((await redis.hget(SESSION_KEYS.registry, mailbox))!);
    const pin = { mailbox, registered_at };
    const config = hubConfig.parse({ pid: a.pid, start: a.start, port: a.port, version: "2.38.0",
      daemon, reconnect: true, pins: { [id]: pin } });
    const hub = nativeHub(config, home);
    const check = () => checkHubInbox(redis, hub, [home], id, pin);
    const post = () => sendMessage(peer, { type: "task", to: mailbox, content: "test" });
    await post();
    assert.equal(await check(), "accepted");
    assert.equal(await check(), "quiet");
    const stale = await hub.idle(id, mailbox);
    assert(stale);
    await stop(a.child);
    rmSync(file);
    await post();
    await assert.rejects(check(), /Hub starting/);
    const b = await start();
    assert.notEqual(b.port, a.port);
    assert.throws(stale, /Hub starting/);
    await assert.rejects(nativeHub({ ...config, reconnect: false }, home).idle(id, mailbox), HubDrift);
    assert.equal(await check(), "accepted");
    assert.equal(await check(), "quiet");
    assert.equal(await checkHubInbox(redis, nativeHub(config, home), [home], id, pin), "quiet");
    const receipts = readFileSync(join(home, "receipts"), "utf8").trim().split("\n").map(Number);
    assert.deepEqual(receipts, [a.pid, b.pid]);
    await start();
    await post();
    await assert.rejects(check(), HubDrift);
    console.log(JSON.stringify({ type: "synthetic", pidChanged: true, portChanged: true,
      authenticated: receipts.length, replayed: 0, rejectedOverlap: true, staleDispatchPrevented: true }));
  } finally {
    await Promise.all([...children].map(stop));
    owner.forceDisconnect();
    peer.forceDisconnect();
    await owned.close();
  }
}
try { await verify(); } finally { rmSync(home, { recursive: true, force: true }); }
