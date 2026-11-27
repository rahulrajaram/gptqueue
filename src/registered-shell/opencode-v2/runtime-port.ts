import { z } from "zod";
import type { OpenCodeRuntimePort } from "../opencode-runtime.js";

/** Structural Promise facade verified on the 2.4.2 host, rather than the legacy SDK. */
export interface OpenCodeV2SessionApi {
  get(input: { sessionID: string }, options?: { signal?: AbortSignal }): Promise<unknown>;
  context(input: { sessionID: string }, options?: { signal?: AbortSignal }): Promise<unknown>;
  wait(input: { sessionID: string }, options?: { signal?: AbortSignal }): Promise<unknown>;
  prompt(input: { sessionID: string; id: string; text: string; delivery: "queue" },
    options?: { signal?: AbortSignal }): Promise<unknown>;
}

const contextMessages = z.array(z.unknown());
const userMessage = z.object({ id: z.string().min(1), type: z.literal("user"), text: z.string() });
const admission = z.object({
  id: z.string(), sessionID: z.string(), type: z.literal("user"),
  payload: z.object({ text: z.string() }), delivery: z.literal("queue"),
});

export const createOpenCodeV2RuntimePort = (
  session: OpenCodeV2SessionApi,
  identity: Readonly<{ sessionID: string; directory: string }>,
  readIdentity: OpenCodeRuntimePort["readIdentity"],
  options: Readonly<{ idleProbeMs?: number; idleReprobeMs?: number; interruptedUntil?: () => number }> = {},
): OpenCodeRuntimePort => {
  let contextFailureLogged = false;
  const logContextFailure = () => {
    if (contextFailureLogged) return;
    contextFailureLogged = true;
    console.error(`[gptqueue] OpenCode V2 session ${JSON.stringify(identity.sessionID)} returned malformed context`);
  };
  const probeIdle = async (signal: AbortSignal, budget: number): Promise<boolean> => {
    const timeout = AbortSignal.timeout(budget);
    try {
      await session.wait({ sessionID: identity.sessionID }, { signal: AbortSignal.any([signal, timeout]) });
      signal.throwIfAborted();
      return true;
    } catch (error) {
      signal.throwIfAborted();
      if (timeout.aborted) return false;
      throw error;
    }
  };
  const admit: OpenCodeRuntimePort["promptAsync"] = async (prompt, signal) => {
    signal.throwIfAborted();
    const result = admission.parse(await session.prompt({
      sessionID: identity.sessionID, id: prompt.messageID, text: prompt.text, delivery: "queue",
    }, { signal }));
    if (result.id !== prompt.messageID || result.sessionID !== identity.sessionID || result.payload.text !== prompt.text) {
      throw new Error("OpenCode V2 prompt admission does not match the exact activation");
    }
  };
  return Object.freeze({
    readIdentity,
    status: async (signal: AbortSignal) => {
      signal.throwIfAborted();
      if (Date.now() < (options.interruptedUntil?.() ?? 0)) return "busy" as const;
      // A loaded idle host gets one longer observation before busy backoff.
      return await probeIdle(signal, options.idleProbeMs ?? 250) ||
        await probeIdle(signal, options.idleReprobeMs ?? 1_000) ? "idle" as const : "busy" as const;
    },
    history: async (signal: AbortSignal) => {
      const parsed = contextMessages.safeParse(await session.context({ sessionID: identity.sessionID }, { signal }));
      if (!parsed.success) { logContextFailure(); throw new Error("OpenCode V2 context is not an array"); }
      return parsed.data.flatMap((item) => {
        const message = userMessage.safeParse(item);
        if (!message.success) {
          if (item !== null && typeof item === "object" && "type" in item && item.type === "user") logContextFailure();
          return [];
        }
        return [{ info: { id: message.data.id, role: "user", sessionID: identity.sessionID },
          parts: [{ type: "text", text: message.data.text }] }];
      });
    },
    promptAsync: admit,
    // 2.4.2 replays the original durable admission for this ID, pending or delivered.
    // It rejects an ID belonging to a different session. Never generate a new ID here.
    recoverPrompt: admit,
  });
};
