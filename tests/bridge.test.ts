import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { beforeAll, expect, it } from "vitest";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { sendMessage } from "../src/mcp-server/tools/send-message.js";
import { CLAIM_KEYS } from "../src/core/keys.js";
import { privateRedisEnv, testRedisUrl } from "./helpers/test-redis.js";
// @ts-expect-error untyped local ESM tooling module
import { ensureTestBuild } from "../scripts/lib/ensure-test-build.mjs";

beforeAll(async () => { await ensureTestBuild(process.cwd()); }, 180_000);

it("bridges a stable exclusive mailbox through argv, waking and settling only explicit claims", async () => {
  const dir = mkdtempSync(join(tmpdir(), "bridge-test-"));
  const name = "bridge-" + randomUUID();
  const sender = new RedisClient(null, testRedisUrl());
  const peer = "peer-" + randomUUID();
  const bin = resolve("bin/gptqueue");
  const wake = join(dir, "wake");
  writeFileSync(join(dir, "guest-runner"), `#!/bin/sh
[ "$1 $2 $3" = "exec development --" ] || exit 3
shift 3
exec "$@"
`, { mode: 0o700 });
  writeFileSync(wake, '#!/bin/sh\n[ "$#" -eq 0 ] && echo woke > "$0.log"\n', { mode: 0o700 });
  const children = new Set<ReturnType<typeof spawn>>();
  function open(runtime = "test-runtime") {
    const child = spawn(bin, ["bridge", name, runtime, bin, wake, "--", "guest-runner", "exec", "development", "--"], {
      env: privateRedisEnv({ ...process.env, PATH: dir + ":" + process.env.PATH, GPTQ_AGENT_SHARED: "1" }, testRedisUrl()),
    });
    children.add(child);
    const closed = once(child, "close");
    const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
    let errors = "";
    child.stderr.on("data", chunk => { errors += chunk; });
    async function read() {
      const line = await lines.next();
      if (line.done) throw new Error("unexpected EOF " + errors);
      return JSON.parse(line.value);
    }
    return { read, closed, errors: () => errors, async command(input: object) {
      child.stdin.write(JSON.stringify(input) + "\n");
      return read();
    }, async close() {
      child.stdin.end();
      expect((await closed)[0], errors).toBe(0);
    } };
  }
  try {
    await sender.register("both", peer);
    const first = open();
    expect(await first.read()).toEqual({ event: "ready", name });
    const conflict = open();
    expect((await conflict.closed)[0]).toBe(1);
    expect(conflict.errors()).toMatch(/held|registered|in use/i);
    const task = (await sendMessage(sender, { type: "task", to: name, content: "hello" })).structuredContent;
    expect(await first.read()).toEqual({ event: "inbox", depth: 1 });
    await expect.poll(() => readFileSync(wake + ".log", "utf8")).toBe("woke\n");
    expect(JSON.parse((await first.command({ op: "peek" })).head).id).toBe(task.message_id);
    expect(await first.command({ op: "claim", session_id: sender.sessionId })).toMatchObject({ status: "error" });
    const held = await first.command({ op: "claim", ttl_seconds: 1 });
    expect(JSON.parse(held.task).id).toBe(task.message_id);
    await first.close();
    const other = open("another-runtime");
    expect(await other.read()).toEqual({ event: "ready", name });
    expect(await other.read()).toEqual({ event: "inbox", depth: 1 });
    const foreign = await other.command({ op: "claim" });
    expect(await other.command({ op: "reply", claim_id: foreign.claim_id, content: "wrong" }))
      .toMatchObject({ status: "error" });
    expect(await sender.getQueueDepth()).toBe(0);
    expect(await other.command({ op: "release", claim_id: foreign.claim_id })).toMatchObject({ released: 1 });
    await other.close();
    const next = open();
    expect(await next.read()).toEqual({ event: "ready", name });
    expect(await next.read()).toEqual({ event: "inbox", depth: 1 });
    expect(await next.command({ op: "ack", claim_id: held.claim_id })).toMatchObject({ status: "error" });
    const { claim_id } = await next.command({ op: "claim" });
    expect(await next.command({ op: "renew", claim_id })).toMatchObject({ status: "ok" });
    const reply = { op: "reply", claim_id, content: "done" };
    expect(await next.command({ ...reply, to: peer })).toMatchObject({ status: "error" });
    // A stale index score can disagree with the JS preflight. Publication
    // must fail without consuming the idempotency key on the Redis side.
    const redis = sender.adapterConnection;
    const index = CLAIM_KEYS.index(name);
    const score = await redis.zscore(index, claim_id);
    await redis.zadd(index, Number(score) + 10000, claim_id);
    expect(await next.command(reply)).toMatchObject({ status: "error", error: { code: "no_active_claim" } });
    expect(await sender.getQueueDepth()).toBe(0);
    await redis.zadd(index, score!, claim_id);
    const result = await next.command(reply);
    expect(result.message_id, JSON.stringify(result)).toBeTruthy();
    expect((await next.command(reply)).message_id).toBe(result.message_id);
    expect(await sender.getQueueDepth()).toBe(1);
    expect(await next.command({ op: "ack", claim_id })).toMatchObject({ acknowledged: 1 });
    expect(await next.command(reply)).toMatchObject({ status: "error" });
    expect(await next.command({ op: "claim" })).toMatchObject({ claimed: false });
    // Quiet updates stay visible to peek, without emitting an inbox event.
    await sendMessage(sender, { to: name, type: "status", content: "progress" });
    await new Promise(resolve => setTimeout(resolve, 2400));
    expect(JSON.parse((await next.command({ op: "peek" })).head).type).toBe("status");
    expect(await next.command({ op: "pending" })).toEqual({ status: "ok", depth: 0, generation: null });
    await sendMessage(sender, { to: name, type: "task", content: "fresh" });
    const snapshot = await next.command({ op: "pending" });
    expect(snapshot).toEqual({ status: "ok", depth: 1, generation: expect.stringMatching(/^[0-9a-f]{64}$/) });
    expect(await next.command({ op: "pending" })).toEqual(snapshot);
    expect(await next.read()).toEqual({ event: "inbox", depth: 1 });
    await new Promise(resolve => setTimeout(resolve, 2400));
    expect((await next.command({ op: "peek" })).status).toBe("ok");
    expect((await next.command({ op: "send", to: peer, content: "new", idempotency_key: "new" })).message_id).toBeTruthy();
    expect(await sender.getQueueDepth()).toBe(2);
    await next.close();
  } finally {
    for (const child of children) if (child.exitCode === null) child.kill();
    sender.forceDisconnect();
    rmSync(dir, { recursive: true, force: true });
  }
}, 30000);
