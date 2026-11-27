import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";
import { describe, expect, it, vi } from "vitest";
import { setupOpenCodeV2, type OpenCodeV2Context } from "../src/registered-shell/opencode-v2/index.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import { testRedisUrl } from "./helpers/test-redis.js";

type Registrar = Parameters<OpenCodeV2Context["tool"]["transform"]>[0];
type HostTool = Parameters<Parameters<Registrar>[0]["add"]>[0];
const fixture = () => {
  const directory = "/owned/project";
  const ids = ["enrolled", "old", "child"].map((name) => `ses_${name}${randomUUID().replaceAll("-", "")}`);
  const tools: HostTool[] = [];
  const admissions = new Map<string, unknown>();
  const ctx: OpenCodeV2Context = {
    app: { version: "2.4.2" }, location: { directory },
    options: { redisUrl: testRedisUrl(), wakeSessionIds: [ids[0]!] },
    tool: { transform: async (register) => register({ add: (tool) => { tools.push(tool); } }) },
    event: { subscribe: async function* ({ signal }) {
      if (!signal.aborted) await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
      yield* [];
    } },
    session: {
      get: vi.fn(async ({ sessionID }) => ({ id: sessionID, location: { directory } })),
      list: vi.fn(async () => ({ data: ids.map((id) => ({ id, location: { directory } })) })),
      hook: vi.fn(), context: vi.fn().mockResolvedValue([]), wait: vi.fn().mockResolvedValue(undefined),
      prompt: vi.fn(async (input) => {
        if (!admissions.has(input.id)) {
          admissions.set(input.id, { id: input.id, sessionID: input.sessionID, type: "user", payload: { text: input.text }, delivery: "queue" });
          throw new Error("lost response after durable admission");
        }
        return admissions.get(input.id);
      }),
    },
  };
  const call = async (name: string, sessionID: string, input: unknown = {}) => {
    const result = await tools.find((tool) => tool.name === name)!.execute(input, { sessionID, signal: new AbortController().signal });
    return JSON.parse(result.content);
  };
  return { ctx, ids, admissions, call };
};

describe("OpenCode V2 backend enrollment", () => {
  it("keeps old sessions and children tools-only and releases selected ownership on disposal", async () => {
    const host = fixture();
    const redis = new Redis(testRedisUrl());
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      const selected = await host.call("gptqueue_get_runtime_status", host.ids[0]!);
      expect(selected.activation_ready).toBe(true);
      for (const id of host.ids.slice(1)) {
        const status = await host.call("gptqueue_get_runtime_status", id!);
        expect(status).toMatchObject({ activation_ready: false, activation_error_code: "v2_wake_not_enabled" });
        expect(await redis.get(SESSION_KEYS.runtimeBinding(status.agent))).toBeNull();
      }
      expect(host.ctx.session.list).not.toHaveBeenCalled();
    } finally { await dispose(); }
    try {
      expect(await redis.get(SESSION_KEYS.runtimeBinding(`gptqueue-opencode-${host.ids[0]}`))).toBeNull();
      await expect(host.call("gptqueue_get_runtime_status", host.ids[0]!)).rejects.toThrow(/disposed/);
    } finally { await redis.quit(); }
  });

  it("excludes explicit workers before opening a mailbox, even with enrolled IDs", async () => {
    const host = fixture();
    const redis = new Redis(testRedisUrl());
    vi.stubEnv("GPTQUEUE_WORKER", "1");
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      await expect(host.call("gptqueue_get_runtime_status", host.ids[0]!)).rejects.toThrow(/HEADLESS_WORKER/);
      for (const id of host.ids) {
        expect(await redis.hget(SESSION_KEYS.registry, `gptqueue-opencode-${id}`)).toBeNull();
      }
      expect(host.ctx.session.prompt).not.toHaveBeenCalled();
    } finally { await dispose(); vi.unstubAllEnvs(); await redis.quit(); }
  });

  it("preserves native idempotent recovery through the real plugin and dispatcher", async () => {
    const host = fixture();
    const sender = new RedisClient(null, testRedisUrl());
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      const recipient = await host.call("gptqueue_get_runtime_status", host.ids[0]!);
      const senderName = `test-ocwake-${randomUUID()}`;
      await sender.register("both", senderName);
      const task = { id: randomUUID(), from: senderName, to: recipient.agent,
        type: "task" as const, timestamp: new Date().toISOString(), payload: { content: "synthetic recovery task" } };
      expect(await sender.sendMessage(task)).toBe(true);
      await vi.waitFor(() => expect(host.ctx.session.prompt).toHaveBeenCalledTimes(2), { timeout: 5_000, interval: 25 });
      expect(host.admissions.size).toBe(1);
      const calls = vi.mocked(host.ctx.session.prompt).mock.calls;
      expect(calls[0]![0]).toEqual(calls[1]![0]);
      const claim = await host.call("gptqueue_claim_tasks", host.ids[0]!);
      expect(JSON.parse(claim.claim.tasks[0]).id).toBe(task.id);
      expect(await host.call("gptqueue_acknowledge_tasks", host.ids[0]!, { claim_id: claim.claim_id }))
        .toMatchObject({ acknowledged: 1 });
    } finally { await dispose(); await sender.unregister(); await sender.shutdown(); }
  });
});
