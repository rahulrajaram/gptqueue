import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";
import { describe, expect, it, vi } from "vitest";
import { setupOpenCodeV2, type OpenCodeV2Context } from "../src/registered-shell/opencode-v2/index.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import { testRedisUrl } from "./helpers/test-redis.js";

type Registrar = Parameters<OpenCodeV2Context["tool"]["transform"]>[0];
type HostTool = Parameters<Parameters<Registrar>[0]["add"]>[0];
const fixture = (options: OpenCodeV2Context["options"] = {}) => {
  const directory = "/owned/project";
  const ids = ["enrolled", "old", "child"].map((name) => `ses_${name}${randomUUID().replaceAll("-", "")}`);
  const tools: HostTool[] = [];
  const admissions = new Map<string, unknown>();
  const ctx: OpenCodeV2Context = {
    app: { version: "2.4.2" }, location: { directory },
    options: { redisUrl: testRedisUrl(), wakeSessionIds: [ids[0]!], ...options },
    tool: { transform: async (register) => register({ add: (tool) => { tools.push(tool); } }) },
    event: { subscribe: async function* ({ signal }) {
      if (!signal.aborted) await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
      yield* [];
    } },
    session: {
      get: vi.fn(async ({ sessionID }) => ({ id: sessionID, location: { directory } })),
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
  it("retries failed session.deleted server cleanup without another host event", async () => {
    const host = fixture();
    let remove!: () => void;
    const deletion = new Promise<void>((resolve) => { remove = resolve; });
    host.ctx.event.subscribe = async function* ({ signal }) {
      await deletion;
      yield { type: "session.deleted", data: { sessionID: host.ids[0] } };
      if (!signal.aborted) await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
    };
    const redis = new Redis(testRedisUrl());
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const dispose = await setupOpenCodeV2(host.ctx);
    let close: ReturnType<typeof vi.spyOn> | undefined;
    try {
      const status = await host.call("gptqueue_get_runtime_status", host.ids[0]!);
      const sessions = SESSION_KEYS.agentSessions(status.agent);
      expect(await redis.scard(sessions)).toBe(1);
      close = vi.spyOn(RedisClient.prototype, "closeCurrentSession").mockRejectedValueOnce(new Error("Redis temporarily unavailable"));
      remove();
      await vi.waitFor(() => expect(close).toHaveBeenCalledTimes(2), { timeout: 4_000 });
      // The spy records invocation before the real Redis cleanup has settled.
      await close.mock.results[1]!.value;
      expect(await redis.scard(sessions)).toBe(0);
      expect(log).toHaveBeenCalledWith(expect.stringContaining("Redis temporarily unavailable"));
    } finally { remove(); close?.mockRestore(); await dispose(); log.mockRestore(); await redis.quit(); }
  });

  it("silently ignores foreign session.created with the real factory", async () => {
    const host = fixture();
    const foreign = host.ids[1]!;
    vi.mocked(host.ctx.session.get).mockImplementation(async ({ sessionID }) => ({ id: sessionID,
      location: { directory: sessionID === foreign ? "/other" : host.ctx.location.directory } }));
    let observed!: () => void;
    const observation = new Promise<void>((resolve) => { observed = resolve; });
    host.ctx.event.subscribe = async function* ({ signal }) {
      yield { type: "session.created", data: { sessionID: foreign } };
      observed();
      if (!signal.aborted) await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
    };
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      await observation;
      await host.call("gptqueue_get_runtime_status", host.ids[0]!);
      expect(log).not.toHaveBeenCalled();
    } finally { await dispose(); log.mockRestore(); }
  });

  it("retries transient enrollment lookup failure without another host event", async () => {
    const host = fixture();
    vi.mocked(host.ctx.session.get).mockRejectedValueOnce(new Error("host temporarily unavailable"));
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const redis = new Redis(testRedisUrl());
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      const key = SESSION_KEYS.runtimeBinding(`gptqueue-opencode-${host.ids[0]}`);
      await vi.waitFor(async () => expect(await redis.get(key)).not.toBeNull(), { timeout: 4_000 });
      expect(log).toHaveBeenCalledWith(expect.stringContaining("host temporarily unavailable"));
    } finally { await dispose(); await redis.quit(); log.mockRestore(); }
  });

  it("logs each permanent enrollment rejection and never binds a fallback directory", async () => {
    const host = fixture();
    vi.mocked(host.ctx.session.get).mockImplementation(async ({ sessionID }) => {
      if (sessionID === host.ids[0]) throw Object.assign(new Error("missing"), { status: 404 });
      return { id: sessionID, location: { directory: "/other" } };
    });
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const redis = new Redis(testRedisUrl());
    const dispose = await setupOpenCodeV2({ ...host.ctx, options: { redisUrl: testRedisUrl(), wakeSessionIds: host.ids } });
    try {
      await vi.waitFor(() => expect(log).toHaveBeenCalledWith(expect.stringContaining("load-time session binding incomplete")));
      for (const id of host.ids) {
        expect(log.mock.calls.some(([line]) => String(line).includes(id!) && String(line).includes("dropped:"))).toBe(true);
        expect(await redis.get(SESSION_KEYS.runtimeBinding(`gptqueue-opencode-${id}`))).toBeNull();
      }
    } finally { await dispose(); await redis.quit(); log.mockRestore(); }
  });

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

  it("observes an accepted queued wake over multiple busy ticks without re-admission", async () => {
    const host = fixture({ wakeIdleProbeMs: 5, wakeIdleReprobeMs: 10 });
    const redis = new Redis(testRedisUrl());
    const sender = new RedisClient(null, testRedisUrl());
    vi.mocked(host.ctx.session.prompt).mockImplementation(async (input) => ({
      ...input, type: "user", payload: { text: input.text },
    }));
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      const recipient = await host.call("gptqueue_get_runtime_status", host.ids[0]!);
      await sender.register("both", `test-ocwake-${randomUUID()}`);
      expect(await sender.sendMessage({ id: randomUUID(), from: sender.agentName!, to: recipient.agent,
        type: "task", timestamp: new Date().toISOString(), payload: { content: "queued while busy" } })).toBe(true);
      await vi.waitFor(() => expect(host.ctx.session.prompt).toHaveBeenCalledTimes(1));
      const history = vi.mocked(host.ctx.session.context);
      const count = history.mock.calls.length;
      history.mockRejectedValueOnce(new Error("temporary observation failure"));
      vi.mocked(host.ctx.session.wait).mockImplementation(async (_input, options) => new Promise((_, reject) => {
        options!.signal!.addEventListener("abort", () => reject(new Error("busy")), { once: true });
      }));
      await vi.waitFor(() => expect(history.mock.calls.length).toBeGreaterThanOrEqual(count + 4), { timeout: 6_000 });
      expect(host.ctx.session.prompt).toHaveBeenCalledTimes(1);
      const record = JSON.parse((await redis.get(SESSION_KEYS.activation(recipient.agent)))!);
      expect(record.state).toBe("accepted");
    } finally { await dispose(); await sender.unregister(); await sender.shutdown(); await redis.quit(); }
  });
});

it.each([false, true])("promotes a tools-only session after creation, transient lookup failure=%s", async (failOnce) => {
  const host = fixture({ wakeNewSessions: true, wakeSessionIds: [] });
  const id = host.ids[1]!;
  let announce!: () => void;
  const creation = new Promise<void>(resolve => { announce = resolve; });
  host.ctx.event.subscribe = async function* ({ signal }) {
    await creation;
    yield { type: "session.created", data: { sessionID: id } };
    if (!signal.aborted) await new Promise<void>(resolve => signal.addEventListener("abort", () => resolve(), { once: true }));
  };
  const dispose = await setupOpenCodeV2(host.ctx);
  try {
    const before = await host.call("gptqueue_get_runtime_status", id);
    expect(before.activation_ready).toBe(false);
    if (failOnce) vi.mocked(host.ctx.session.get).mockRejectedValueOnce(new Error("temporary failure"));
    const sender = new RedisClient(null, testRedisUrl());
    try {
      await sender.register("both", `test-ocwake-${randomUUID()}`);
      announce();
      await sender.sendMessage({ id: randomUUID(), from: sender.agentName!, to: before.agent,
        type: "task", timestamp: new Date().toISOString(), payload: { content: "wake without a tool call" } });
      await vi.waitFor(() => expect(host.ctx.session.prompt).toHaveBeenCalled(), { timeout: 5000 });
    } finally { await sender.unregister(); await sender.shutdown(); }
  } finally { announce(); await dispose(); }
});

it.each([false, true])("leaves a definitively rejected session unenrolled after initial validation=%s", async validated => {
  const host = fixture({ wakeNewSessions: true, wakeSessionIds: [] });
  const id = host.ids[1]!;
  let complete!: () => void;
  const handled = new Promise<void>(resolve => { complete = resolve; });
  if (validated) vi.mocked(host.ctx.session.get).mockResolvedValueOnce({ id, location: host.ctx.location });
  vi.mocked(host.ctx.session.get).mockRejectedValueOnce({ status: 404 });
  host.ctx.event.subscribe = async function* ({ signal }) {
    yield { type: "session.created", data: { sessionID: id } };
    complete();
    if (!signal.aborted) await new Promise<void>(resolve => signal.addEventListener("abort", () => resolve(), { once: true }));
  };
  const dispose = await setupOpenCodeV2(host.ctx);
  try {
    await handled;
    expect((await host.call("gptqueue_get_runtime_status", id)).activation_ready).toBe(false);
  } finally { await dispose(); }
});

it("does not retry a creation lookup after plugin disposal", async () => {
  const host = fixture({ wakeNewSessions: true, wakeSessionIds: [] });
  const id = host.ids[1]!;
  let started!: () => void;
  const pending = new Promise<void>(resolve => { started = resolve; });
  host.ctx.event.subscribe = async function* () {
    yield { type: "session.created", data: { sessionID: id } };
  };
  vi.mocked(host.ctx.session.get).mockImplementationOnce(async (_, options) => {
    started();
    return new Promise<never>((_, reject) => {
      options!.signal!.addEventListener("abort", () => reject(new Error("disposed")), { once: true });
    });
  });
  const dispose = await setupOpenCodeV2(host.ctx);
  await pending;
  await dispose();
  await new Promise(resolve => setImmediate(resolve));
  expect(host.ctx.session.get).toHaveBeenCalledTimes(1);
});

it("recovers a verified new session on the next execution event after lookup retries expire", async () => {
  const host = fixture({ wakeNewSessions: true, wakeSessionIds: [] });
  const id = host.ids[1]!;
  let resume!: () => void;
  const restored = new Promise<void>(resolve => { resume = resolve; });
  let created!: () => void;
  const processed = new Promise<void>(resolve => { created = resolve; });
  host.ctx.event.subscribe = async function* ({ signal }) {
    yield { type: "session.created", data: { sessionID: id } };
    created();
    await restored;
    yield { type: "session.execution.succeeded", data: { sessionID: id } };
    if (!signal.aborted) await new Promise<void>(resolve => signal.addEventListener("abort", () => resolve(), { once: true }));
  };
  const get = vi.mocked(host.ctx.session.get);
  get.mockRejectedValue(new Error("temporary outage"));
  const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
  const redis = new Redis(testRedisUrl());
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  const dispose = await setupOpenCodeV2(host.ctx);
  try {
    await processed;
    await vi.advanceTimersByTimeAsync(32_000);
    expect(log).toHaveBeenCalledWith(expect.stringContaining("failed after 5 attempts"));
    vi.useRealTimers();
    get.mockResolvedValue({ id, location: host.ctx.location });
    resume();
    const key = SESSION_KEYS.runtimeBinding(`gptqueue-opencode-${id}`);
    await vi.waitFor(async () => expect(await redis.get(key)).not.toBeNull(), { timeout: 4000 });
  } finally { vi.useRealTimers(); resume(); await dispose(); log.mockRestore(); await redis.quit(); }
});
