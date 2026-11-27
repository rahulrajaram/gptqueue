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

const contextMessages = z.array(z.object({ id: z.string().min(1), type: z.string(), text: z.string().optional() }));
const admission = z.object({
  id: z.string(), sessionID: z.string(), type: z.literal("user"),
  payload: z.object({ text: z.string() }), delivery: z.literal("queue"),
});

export const createOpenCodeV2RuntimePort = (
  session: OpenCodeV2SessionApi,
  identity: Readonly<{ sessionID: string; directory: string }>,
  readIdentity: OpenCodeRuntimePort["readIdentity"],
): OpenCodeRuntimePort => {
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
      // wait is an observation, not a prompt. A short local timeout means busy;
      // host failures and caller cancellation must remain unavailable.
      const timeout = AbortSignal.timeout(50);
      const probe = AbortSignal.any([signal, timeout]);
      try {
        await session.wait({ sessionID: identity.sessionID }, { signal: probe });
        signal.throwIfAborted();
        return "idle" as const;
      } catch (error) {
        signal.throwIfAborted();
        if (timeout.aborted) return "busy" as const;
        throw error;
      }
    },
    history: async (signal: AbortSignal) => contextMessages.parse(
      await session.context({ sessionID: identity.sessionID }, { signal }),
    ).flatMap((message) => message.type === "user" && message.text !== undefined ? [{
      info: { id: message.id, role: "user", sessionID: identity.sessionID },
      parts: [{ type: "text", text: message.text }],
    }] : []),
    promptAsync: admit,
    // 2.4.2 replays the original durable admission for this ID, pending or delivered.
    // It rejects an ID belonging to a different session. Never generate a new ID here.
    recoverPrompt: admit,
  });
};
