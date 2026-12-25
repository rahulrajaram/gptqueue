import { beforeEach, describe, expect, it, vi } from "vitest";
import { z } from "zod";
import { testRedisUrl } from "./helpers/test-redis.js";
import { createOpenCodePlugin } from "../src/registered-shell/opencode-plugin-factory.js";
import { setupOpenCodeV2, type OpenCodeV2Context } from "../src/registered-shell/opencode-v2/index.js";

vi.mock("../src/registered-shell/opencode-plugin-factory.js", async (original) => ({
  ...await original<typeof import("../src/registered-shell/opencode-plugin-factory.js")>(),
  createOpenCodePlugin: vi.fn(),
}));

const directory = "/owned/project";
const redisUrl = "redis://owned.invalid:6379/0";
const exact = { id: "ses_exact", location: { directory } };
const sibling = { id: "ses_sibling", location: { directory: "/owned/project-other" } };

const hooks = {
  tool: {
    gptqueue_test: {
      description: "Fixture tool",
      args: { value: z.string() },
      execute: vi.fn().mockResolvedValue({
        title: "fixture",
        output: JSON.stringify({ content: [{ type: "text", text: "bound response" }] }),
      }),
    },
  },
  event: vi.fn(),
  "chat.message": vi.fn(),
  "experimental.chat.system.transform": vi.fn(),
  deferredSessions: vi.fn(),
  dispose: vi.fn().mockResolvedValue(undefined),
};

type ToolRegistrar = Parameters<OpenCodeV2Context["tool"]["transform"]>[0];
type HostTool = Parameters<Parameters<ToolRegistrar>[0]["add"]>[0];

const fakeHost = (options: OpenCodeV2Context["options"] = { redisUrl }) => {
  const tools: HostTool[] = [];
  const subscribe = vi.fn(async function* (_input: Parameters<OpenCodeV2Context["event"]["subscribe"]>[0]) {
    yield { type: "session.created", data: { sessionID: sibling.id } };
    yield { type: "session.deleted", data: { sessionID: exact.id } };
    if (!_input.signal.aborted) await new Promise<void>((resolve) => _input.signal.addEventListener("abort", () => resolve(), { once: true }));
  });
  const get = vi.fn(async ({ sessionID }: { sessionID: string }) => sessionID === sibling.id ? sibling : exact);
  const ctx: OpenCodeV2Context = {
    app: { version: "2.4.2" },
    location: { directory },
    options,
    session: {
      get,
      hook: vi.fn(),
      context: vi.fn().mockResolvedValue([]),
      wait: vi.fn().mockResolvedValue(undefined),
      prompt: vi.fn(),
    },
    event: { subscribe },
    tool: { transform: async (register) => register({ add: (tool) => { tools.push(tool); } }) },
  };
  return { ctx, tools, subscribe };
};

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(createOpenCodePlugin).mockReturnValue(hooks);
});

describe("OpenCode V2 setup", () => {
  it.each([{}, { redisUrl: "" }, { redisUrl: "invalid" }, { redisUrl: "https://localhost/0" }])(
    "rejects missing or invalid endpoint options %j",
    async (options) => {
      await expect(setupOpenCodeV2(fakeHost(options).ctx)).rejects.toThrow(/options.redisUrl/);
      expect(createOpenCodePlugin).not.toHaveBeenCalled();
    },
  );

  it("rejects missing options even when REDIS_URL names a valid endpoint", async () => {
    vi.stubEnv("REDIS_URL", testRedisUrl());
    try {
      await expect(setupOpenCodeV2(fakeHost({}).ctx)).rejects.toThrow(/options.redisUrl is required/);
      expect(createOpenCodePlugin).not.toHaveBeenCalled();
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it("registers tools and binds only the exact session and directory", async () => {
    const host = fakeHost();
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      const [input] = vi.mocked(createOpenCodePlugin).mock.calls[0]!;
      expect(input.client.session.list).toBeUndefined();
      const [tool] = host.tools;
      expect(tool?.name).toBe("gptqueue_test");
      const signal = new AbortController().signal;
      await expect(tool!.execute({ value: "fixture" }, { sessionID: exact.id, signal }))
        .resolves.toEqual({ content: "bound response" });
      expect(hooks.tool.gptqueue_test.execute).toHaveBeenCalledWith(
        { value: "fixture" }, { sessionID: exact.id, directory, abort: signal },
      );
      for (const sessionID of [sibling.id, "ses_mismatch"]) {
        await expect(tool!.execute({}, { sessionID, signal })).rejects.toThrow(/plugin location/);
      }
      expect(hooks.tool.gptqueue_test.execute).toHaveBeenCalledTimes(1);
      expect(hooks["chat.message"]).not.toHaveBeenCalled();
    } finally {
      await dispose();
    }
  });

  it("silently skips session.created outside the plugin directory", async () => {
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const dispose = await setupOpenCodeV2(fakeHost().ctx);
    try {
      await vi.waitFor(() => expect(hooks.event).toHaveBeenCalledTimes(1));
      expect(hooks["chat.message"]).not.toHaveBeenCalled();
      expect(log).not.toHaveBeenCalled();
    } finally { await dispose(); log.mockRestore(); }
  });

  it.each([undefined, 2, 0, 101, "2"])("configures accepted idle ticks from %j", async (wakeAcceptedIdleTicks) => {
    const dispose = await setupOpenCodeV2(fakeHost({ redisUrl, wakeAcceptedIdleTicks }).ctx);
    try {
      expect(vi.mocked(createOpenCodePlugin).mock.calls[0]![1]!.runtimeOptions)
        .toMatchObject({ acceptedIdleTicks: wakeAcceptedIdleTicks === 2 ? 2 : 3 });
    } finally { await dispose(); }
  });

  it("defaults to tools only and forwards deletion and disposal to the session owner", async () => {
    const host = fakeHost();
    const dispose = await setupOpenCodeV2(host.ctx);
    const [input, options] = vi.mocked(createOpenCodePlugin).mock.calls[0]!;
    const [subscription] = host.subscribe.mock.calls[0]!;
    try {
      expect(options).toMatchObject({ redisUrl });
      expect(typeof options!.activationUnavailableReason).toBe("function");
      if (typeof options!.activationUnavailableReason === "function") {
        expect(options!.activationUnavailableReason({ sessionID: exact.id, directory })).toBe("v2_wake_not_enabled");
      }
      expect(subscription.types).toEqual(["session.created", "session.deleted"]);
      for (const stub of [input.client.session.status, input.client.session.messages, input.client.session.promptAsync]) {
        await expect(Reflect.apply(stub, undefined, [])).rejects.toThrow(/native wake is unqualified/);
      }
      await vi.waitFor(() => expect(hooks.event).toHaveBeenCalledExactlyOnceWith({
        event: { type: "session.deleted", properties: { info: { id: exact.id, directory } } },
      }));
    } finally {
      await dispose();
    }
    expect(subscription.signal.aborted).toBe(true);
    expect(hooks.dispose).toHaveBeenCalledTimes(1);
  });

  it("enrolls only explicit exact IDs, excluding old sessions and new children", async () => {
    const host = fakeHost({ redisUrl, wakeSessionIds: [exact.id] });
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      const [input, options] = vi.mocked(createOpenCodePlugin).mock.calls[0]!;
      expect(input.client.session.list).toBeUndefined();
      expect(options!.bootstrapSessionIds).toEqual([exact.id]);
      if (typeof options!.activationUnavailableReason !== "function") throw new Error("missing wake gate");
      expect(options!.activationUnavailableReason({ sessionID: exact.id, directory })).toBeUndefined();
      for (const sessionID of ["ses_old", "ses_child"]) {
        expect(options!.activationUnavailableReason({ sessionID, directory })).toBe("v2_wake_not_enabled");
      }
    } finally { await dispose(); }
  });

  it("rejects lookup of IDs from another location or mismatched native records", async () => {
    const host = fakeHost({ redisUrl, wakeSessionIds: [sibling.id, "ses_missing"] });
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      const [input] = vi.mocked(createOpenCodePlugin).mock.calls[0]!;
      for (const id of [sibling.id, "ses_missing"]) {
        await expect(input.client.session.get({ path: { id } })).rejects.toThrow(/plugin location/);
      }
    } finally { await dispose(); }
  });

  it.each(["2.4.1", "2.4.3", "unknown"])("keeps tools only on unqualified host %s", async (version) => {
    const host = fakeHost({ redisUrl, wakeSessionIds: [exact.id] });
    const dispose = await setupOpenCodeV2({ ...host.ctx, app: { version } });
    expect(vi.mocked(createOpenCodePlugin).mock.calls[0]![1]!.bootstrapSessionIds).toEqual([]);
    expect(host.tools.length).toBeGreaterThan(0);
    expect(host.subscribe.mock.calls[0]![0].types).toEqual(["session.created", "session.deleted"]);
    await dispose();
  });

  it.each([true, "ses_exact", [""], ["../other"], [exact.id, "bad"], Array.from({ length: 33 }, (_, i) => `ses_${i}`)]
    .map((wakeSessionIds) => ({ wakeSessionIds })))("keeps tools only for malformed wake enrollment %j", async ({ wakeSessionIds }) => {
    const host = fakeHost({ redisUrl, wakeSessionIds });
    const dispose = await setupOpenCodeV2(host.ctx);
    expect(vi.mocked(createOpenCodePlugin).mock.calls[0]![1]!.bootstrapSessionIds).toEqual([]);
    expect(host.tools.length).toBeGreaterThan(0);
    await dispose();
  });

  it("uses only host-resolved options and never overlays environment wake settings", async () => {
    vi.stubEnv("GPTQUEUE_WAKE_SESSION_IDS", exact.id);
    const dispose = await setupOpenCodeV2(fakeHost({ redisUrl }).ctx);
    try {
      const [input] = vi.mocked(createOpenCodePlugin).mock.calls[0]!;
      expect(input.client.session.list).toBeUndefined();
    } finally { await dispose(); vi.unstubAllEnvs(); }
  });

  it("quiesces enrolled wake ownership when the native subscription stops", async () => {
    const host = fakeHost({ redisUrl, wakeSessionIds: [exact.id] });
    host.ctx.event.subscribe = async function* () { yield await Promise.reject(new Error("stream lost")); };
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      await vi.waitFor(() => expect(hooks.dispose).toHaveBeenCalledTimes(1));
      expect(log).toHaveBeenCalledWith(expect.stringContaining("subscription stopped"));
      await dispose();
      expect(hooks.dispose).toHaveBeenCalledTimes(1);
    } finally { await dispose(); log.mockRestore(); }
  });

  it("continues consuming after a session.created handler rejects", async () => {
    const host = fakeHost({ redisUrl, wakeSessionIds: [exact.id] });
    hooks["chat.message"].mockRejectedValueOnce(new Error("Redis loading"));
    host.ctx.event.subscribe = async function* ({ signal }) {
      yield { type: "session.created", data: { sessionID: exact.id } };
      yield { type: "session.deleted", data: { sessionID: exact.id } };
      if (!signal.aborted) await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
    };
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      await vi.waitFor(() => expect(hooks.event).toHaveBeenCalledTimes(1));
      expect(hooks.dispose).not.toHaveBeenCalled();
      expect(log).toHaveBeenCalledWith(expect.stringContaining("Redis loading"));
      await host.tools[0]!.execute({ value: "still usable" }, { sessionID: exact.id, signal: new AbortController().signal });
    } finally { await dispose(); log.mockRestore(); }
  });

  it("maps success and failure to idle but backs off after a user interrupt", async () => {
    const host = fakeHost({ redisUrl, wakeSessionIds: [exact.id] });
    host.ctx.event.subscribe = async function* ({ signal }) {
      yield { type: "session.execution.succeeded", data: { sessionID: exact.id } };
      yield { type: "session.execution.failed", data: { sessionID: exact.id } };
      yield { type: "session.execution.interrupted", data: { sessionID: exact.id } };
      if (!signal.aborted) await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
    };
    const dispose = await setupOpenCodeV2(host.ctx);
    try {
      await vi.waitFor(() => expect(hooks.event).toHaveBeenCalledTimes(2));
      expect(hooks.event).toHaveBeenCalledWith({ event: { type: "session.idle", properties: { sessionID: exact.id } } });
      const [input, options] = vi.mocked(createOpenCodePlugin).mock.calls[0]!;
      const port = await options!.runtimePort!(input.client, { sessionID: exact.id, directory });
      expect(await port.status(new AbortController().signal)).toBe("busy");
      expect(host.ctx.session.wait).not.toHaveBeenCalled();
    } finally { await dispose(); }
  });
});

it.each([true, false])("auto-enrolls only fresh root sessions, child=%s", async (child) => {
  const host = fakeHost({ redisUrl, wakeNewSessions: true });
  const dispose = await setupOpenCodeV2({
    ...host.ctx,
    session: { ...host.ctx.session, get: async () => ({ ...exact, parentID: child ? "ses_parent" : undefined }) },
    event: { async *subscribe({ signal }) {
      yield { type: "session.created", data: { sessionID: exact.id } };
      if (!signal.aborted) await new Promise(resolve => signal.addEventListener("abort", resolve, { once: true }));
    } },
  });
  try {
    await vi.waitFor(() => expect(hooks["chat.message"]).toHaveBeenCalled());
    const gate = vi.mocked(createOpenCodePlugin).mock.calls[0]![1]!.activationUnavailableReason;
    if (typeof gate !== "function") throw new Error("missing wake gate");
    expect(gate({ sessionID: exact.id, directory })).toBe(child ? "v2_wake_not_enabled" : undefined);
    expect(gate({ sessionID: "ses_history", directory })).toBe("v2_wake_not_enabled");
  } finally { await dispose(); }
});

it("enrolls a validated tool lookup that overtakes the creation lookup", async () => {
  const host = fakeHost({ redisUrl, wakeNewSessions: true });
  let finish!: (value: typeof exact) => void;
  const pending = new Promise<typeof exact>(resolve => { finish = resolve; });
  const get = vi.fn(async () => exact).mockReturnValueOnce(pending);
  const dispose = await setupOpenCodeV2({
    ...host.ctx, session: { ...host.ctx.session, get },
    event: { async *subscribe({ signal }) {
      yield { type: "session.created", data: { sessionID: exact.id } };
      if (!signal.aborted) await new Promise(resolve => signal.addEventListener("abort", resolve, { once: true }));
    } },
  });
  try {
    await vi.waitFor(() => expect(get).toHaveBeenCalledTimes(1));
    await host.tools[0]!.execute({ value: "fixture" }, { sessionID: exact.id, signal: new AbortController().signal });
    const gate = vi.mocked(createOpenCodePlugin).mock.calls[0]![1]!.activationUnavailableReason;
    if (typeof gate !== "function") throw new Error("missing wake gate");
    expect(gate({ sessionID: exact.id, directory })).toBeUndefined();
  } finally { finish(exact); await dispose(); }
});

it("does not finish setup when the wake subscription ends during tool registration", async () => {
  const host = fakeHost({ redisUrl, wakeNewSessions: true });
  const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
  try {
    await expect(setupOpenCodeV2({
      ...host.ctx,
      event: { async *subscribe() { yield* []; } },
      tool: { transform: async () => { await vi.waitFor(() => expect(hooks.dispose).toHaveBeenCalled()); } },
    })).rejects.toThrow();
    expect(host.ctx.session.hook).not.toHaveBeenCalled();
    expect(hooks.dispose).toHaveBeenCalledOnce();
  } finally { log.mockRestore(); }
});

it("warns when only automatic enrollment is requested on an unqualified host", async () => {
  const host = fakeHost({ redisUrl, wakeNewSessions: true });
  const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
  try {
    const dispose = await setupOpenCodeV2({ ...host.ctx, app: { version: "unqualified" } });
    await dispose();
    expect(log).toHaveBeenCalledWith(expect.stringContaining("2.4.2"));
  } finally { log.mockRestore(); }
});
