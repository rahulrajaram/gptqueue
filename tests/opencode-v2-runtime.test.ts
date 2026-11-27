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
  it("recovers a lost admission response with the same durable ID after port replacement", async () => {
    const host = fake();
    const prompt = host.session.prompt.getMockImplementation()!;
    host.session.prompt.mockImplementationOnce(async (input) => { await prompt(input); throw new Error("response lost"); });
    const first = await createOpenCodeRuntime(binding, host.port());
    expect(await first.activate(request, signal())).toEqual({ status: "ambiguous" });
    await first.close();
    const restarted = await createOpenCodeRuntime(binding, host.port());
    expect(await restarted.activate({ ...request, recover_only: true }, signal())).toEqual({ status: "queued" });
    expect(host.admitted.size).toBe(1);
    expect(host.session.prompt.mock.calls.map(([input]) => input.id)).toEqual([nativeMessageId("operation"), nativeMessageId("operation")]);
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
