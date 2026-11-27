import { describe, expect, it, vi } from "vitest";
import { createOpenCodeV2RuntimePort } from "../src/registered-shell/opencode-v2/runtime-port.js";
import { createOpenCodeRuntime, nativeMessageId } from "../src/registered-shell/opencode-runtime.js";

const identity = { sessionID: "ses_owned", directory: "/owned" };
const binding = { client: "opencode" as const, runtime_id: identity.sessionID, working_directory: identity.directory, epoch: identity.sessionID };
const readIdentity = async () => ({ runtime_id: identity.sessionID, working_directory: identity.directory });
const request = { operation_id: "operation", prompt: "claim your inbox" };
const signal = () => new AbortController().signal;
const fake = () => {
  // Synthetic durable native admission store, shared across port instances.
  const admitted = new Map<string, unknown>();
  const session = {
    get: vi.fn(),
    context: vi.fn().mockResolvedValue([]),
    wait: vi.fn().mockResolvedValue(undefined),
    prompt: vi.fn(async (input: { id: string; sessionID: string; text: string; delivery: "queue" }) => {
      if (!admitted.has(input.id)) admitted.set(input.id, {
        id: input.id, sessionID: input.sessionID, payload: { text: input.text }, type: "user", delivery: "queue",
      });
      return admitted.get(input.id);
    }),
  };
  return { session, admitted, port: () => createOpenCodeV2RuntimePort(session, identity, readIdentity) };
};

describe("OpenCode V2 native port", () => {
  it("ignores unexpected context items and logs malformed user items once", async () => {
    const host = fake();
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    host.session.context.mockResolvedValue([null, 7, {}, { type: "idle" }, { type: "assistant" },
      { type: "user", id: 3 }, { type: "user", id: "msg_good", text: "valid" }]);
    const port = host.port();
    try {
      for (let i = 0; i < 3; i++) expect(await port.history(signal())).toEqual([
        { info: { id: "msg_good", role: "user", sessionID: identity.sessionID }, parts: [{ type: "text", text: "valid" }] },
      ]);
      expect(log).toHaveBeenCalledTimes(1);
      const runtime = await createOpenCodeRuntime(binding, port);
      expect(await runtime.activate(request, signal())).toEqual({ status: "queued" });
      expect(host.session.prompt).toHaveBeenCalledTimes(1);
    } finally { log.mockRestore(); }
  });

  it("logs a non-array context once and preserves uncertainty", async () => {
    const host = fake();
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    host.session.context.mockResolvedValue({ unexpected: true });
    const runtime = await createOpenCodeRuntime(binding, host.port());
    try {
      for (let i = 0; i < 2; i++) expect(await runtime.activate(request, signal())).toEqual({ status: "ambiguous" });
      expect(log).toHaveBeenCalledTimes(1);
      expect(host.session.prompt).not.toHaveBeenCalled();
    } finally { log.mockRestore(); }
  });

  it("re-probes a slow idle host with a longer configurable budget", async () => {
    const host = fake();
    host.session.wait.mockImplementationOnce(async (_input, options) => new Promise((_, reject) => {
      options.signal.addEventListener("abort", () => reject(new Error("timeout")), { once: true });
    }));
    const port = createOpenCodeV2RuntimePort(host.session, identity, readIdentity, { idleProbeMs: 5, idleReprobeMs: 100 });
    expect(await port.status(signal())).toBe("idle");
    expect(host.session.wait).toHaveBeenCalledTimes(2);
  });

  it("respects the user interrupt backoff until it expires", async () => {
    const host = fake();
    let deadline = Date.now() + 60_000;
    const port = createOpenCodeV2RuntimePort(host.session, identity, readIdentity, { interruptedUntil: () => deadline });
    const runtime = await createOpenCodeRuntime(binding, port);
    expect(await runtime.activate(request, signal())).toEqual({ status: "busy" });
    expect(host.session.prompt).not.toHaveBeenCalled();
    deadline = 0;
    expect(await runtime.activate(request, signal())).toEqual({ status: "queued" });
  });

  it.each(["submitting", "ambiguous"] as const)("recovers a %s admission with the same durable ID after port replacement", async (recovery_state) => {
    const host = fake();
    const prompt = host.session.prompt.getMockImplementation()!;
    host.session.prompt.mockImplementationOnce(async (input) => { await prompt(input); throw new Error("response lost"); });
    const first = await createOpenCodeRuntime(binding, host.port());
    expect(await first.activate(request, signal())).toEqual({ status: "ambiguous" });
    await first.close();
    const restarted = await createOpenCodeRuntime(binding, host.port());
    expect(await restarted.activate({ ...request, recover_only: true, recovery_state }, signal())).toEqual({ status: "queued" });
    expect(host.admitted.size).toBe(1);
    expect(host.session.prompt.mock.calls.map(([input]) => input.id)).toEqual([nativeMessageId("operation"), nativeMessageId("operation")]);
  });

  it("re-admits a compacted accepted activation once after three consecutive idle ticks", async () => {
    const host = fake();
    host.session.context.mockResolvedValue([{ type: "compaction", status: "completed", summary: "owned summary" }]);
    const runtime = await createOpenCodeRuntime(binding, host.port());
    const accepted = { ...request, recover_only: true, recovery_state: "accepted" as const };
    for (let tick = 0; tick < 2; tick++) {
      expect(await runtime.activate(accepted, signal())).toEqual({ status: "queued" });
    }
    expect(host.session.prompt).not.toHaveBeenCalled();
    for (let tick = 0; tick < 5; tick++) {
      expect(await runtime.activate({ ...request, recover_only: true, recovery_state: "accepted" }, signal())).toEqual({ status: "queued" });
    }
    expect(host.session.prompt).toHaveBeenCalledExactlyOnceWith({ sessionID: identity.sessionID,
      id: nativeMessageId(request.operation_id), text: "GPTQueue activation operation: operation\nclaim your inbox", delivery: "queue" },
    { signal: expect.any(AbortSignal) });
  });

  it("requires consecutive idle ticks and honours a configurable accepted threshold", async () => {
    const host = fake();
    const port = host.port();
    const status = vi.fn().mockResolvedValue("idle");
    const runtime = await createOpenCodeRuntime(binding, { ...port, status }, { acceptedIdleTicks: 2 });
    const accepted = { ...request, recover_only: true, recovery_state: "accepted" as const };
    await runtime.activate(accepted, signal());
    status.mockResolvedValueOnce("busy");
    await runtime.activate(accepted, signal());
    await runtime.activate(accepted, signal());
    host.session.context.mockRejectedValueOnce(new Error("observation lost"));
    await runtime.activate(accepted, signal());
    await runtime.activate(accepted, signal());
    status.mockRejectedValueOnce(new Error("status lost"));
    await runtime.activate(accepted, signal());
    await runtime.activate(accepted, signal());
    expect(host.session.prompt).not.toHaveBeenCalled();
    await runtime.activate(accepted, signal());
    expect(host.session.prompt).toHaveBeenCalledTimes(1);
  });

  it("does not repeatedly replay an accepted wake after another response loss", async () => {
    const host = fake();
    host.session.prompt.mockRejectedValue(new Error("response lost"));
    const runtime = await createOpenCodeRuntime(binding, host.port(), { acceptedIdleTicks: 1 });
    const accepted = { ...request, recover_only: true, recovery_state: "accepted" as const };
    expect(await runtime.activate(accepted, signal())).toEqual({ status: "ambiguous" });
    for (let i = 0; i < 4; i++) expect(await runtime.activate(accepted, signal())).toEqual({ status: "queued" });
    expect(host.session.prompt).toHaveBeenCalledTimes(1);
  });

  it("reconciles delivered messages from exact native context without re-admission", async () => {
    const host = fake();
    host.session.context.mockResolvedValue([{ id: nativeMessageId("operation"), type: "user", text: "GPTQueue activation operation: operation\nclaim your inbox" }]);
    const runtime = await createOpenCodeRuntime(binding, host.port());
    expect(await runtime.activate({ ...request, recover_only: true }, signal())).toEqual({ status: "completed", turn_id: nativeMessageId("operation") });
    expect(host.session.prompt).not.toHaveBeenCalled();
    expect(host.session.context).toHaveBeenCalledWith({ sessionID: identity.sessionID }, { signal: expect.any(AbortSignal) });
  });

  it.each([
    { id: "msg_wrong" }, { sessionID: "ses_other" }, { payload: { text: "wrong marker" } },
    { delivery: "steer" }, { type: "synthetic" },
  ])("rejects a conflicting native admission %j", async (change) => {
    const host = fake();
    host.session.prompt.mockResolvedValue({ id: nativeMessageId("operation"), sessionID: identity.sessionID, payload: { text: "GPTQueue activation operation: operation\nclaim your inbox" }, type: "user", delivery: "queue", ...change });
    const runtime = await createOpenCodeRuntime(binding, host.port());
    expect(await runtime.activate({ ...request, recover_only: true }, signal())).toEqual({ status: "ambiguous" });
  });

  it("observes busy turns without admitting a prompt", async () => {
    const host = fake();
    host.session.wait.mockImplementation(async (_input, options) => new Promise((_, reject) => {
      options.signal.addEventListener("abort", () => reject(new Error("interrupted")), { once: true });
    }));
    const runtime = await createOpenCodeRuntime(binding, host.port());
    expect(await runtime.activate(request, signal())).toEqual({ status: "busy" });
    expect(host.session.prompt).not.toHaveBeenCalled();
    host.session.wait.mockResolvedValue(undefined);
    expect(await runtime.activate(request, signal())).toEqual({ status: "queued" });
  });

  it("keeps native wait failures unavailable and respects cancellation", async () => {
    const host = fake();
    host.session.wait.mockRejectedValue(new Error("host failed"));
    const port = host.port();
    await expect(port.status(signal())).rejects.toThrow("host failed");
    const aborted = new AbortController(); aborted.abort();
    await expect(port.status(aborted.signal)).rejects.toThrow();
    await expect(port.promptAsync({ messageID: "msg_test", text: "fixture" }, aborted.signal)).rejects.toThrow();
    expect(host.session.prompt).not.toHaveBeenCalled();
  });
});
