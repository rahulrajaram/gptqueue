import { z } from "zod";
import type { RedisClient } from "../redis-client.js";
import { toolResult } from "../tool-result.js";
import { AGENT_NAME_PATTERN, AGENT_NAME_RULE } from "../../core/session-store.js";
import {
  RUNTIME_CLIENT_PATTERN,
  RUNTIME_ID_PATTERN,
  RUNTIME_WORKING_DIRECTORY_MAX,
  RUNTIME_WORKING_DIRECTORY_PATTERN,
  runtimeIdentityFromArgument,
} from "../../core/runtime-continuity.js";

/**
 * Optional, non-secret runtime identity (ID-5 continuity only; see
 * core/runtime-continuity.ts). Strict: unknown fields are refused.
 */
export const runtimeIdentitySchema = z.strictObject({
  client: z
    .string()
    .regex(RUNTIME_CLIENT_PATTERN, "client must be 1-32 characters: a lowercase letter, then lowercase letters, digits, '_' or '-'.")
    .describe("Client kind, e.g. claude, opencode or your HTTP client's name."),
  runtime_id: z
    .string()
    .regex(RUNTIME_ID_PATTERN, "runtime_id must be 1-256 printable ASCII characters without whitespace.")
    .describe("Stable id of the runtime this client speaks for (for example its session id); it must stay the same across a restart of this client."),
  working_directory: z
    .string()
    .max(RUNTIME_WORKING_DIRECTORY_MAX)
    .regex(RUNTIME_WORKING_DIRECTORY_PATTERN, "working_directory must not contain control characters.")
    .optional()
    .describe("Optional working directory of the runtime; part of the continuity value, so pass the same one after a restart."),
});

export const registerAgentSchema = z.object({
  name: z
    .string()
    .regex(AGENT_NAME_PATTERN, `Agent name must have ${AGENT_NAME_RULE}.`)
    .describe(
      "Name for this agent. Ask the user to choose one if not already known."
    ),
  role: z
    .enum(["publisher", "consumer", "both"])
    .describe("Role of this agent: publisher, consumer, or both"),
  description: z
    .string()
    .describe(
      "Human-readable description of what this agent does and what it can help with. Other agents use this to decide who to talk to. Be specific."
    ),
  shared: z
    .boolean()
    .optional()
    .describe(
      "Opt into sharing this name with other live sessions that also opted in. Names are exclusive by default: registering a name a live session holds fails with AGENT_NAME_HELD. Defaults to GPTQ_AGENT_SHARED=1 when set."
    ),
  runtime_identity: runtimeIdentitySchema
    .optional()
    .describe(
      "Optional stable identity of the runtime behind this client. After a restart, a fresh registration under the same name with the same runtime_identity can still answer (result/error) tasks received before the restart; a different one is refused with RECIPIENT_REGISTRATION_CHANGED. Not a credential and never proof of sender; ignored when the host already declared one."
    ),
});

/**
 * Best-effort runtime_ready side effect: after a runtime registers under the
 * same durable actor id, any still-outstanding wake lease for that actor is
 * cleared. A clear failure must NOT fail registration, so errors are swallowed.
 */
async function clearOutstandingWakeLease(
  client: RedisClient,
  actorId: string
): Promise<void> {
  try {
    const lease = await client.wakeLease.get(actorId);
    if (lease !== null) {
      await client.wakeLease.clear({ actor_id: actorId, lease_id: lease.lease_id });
    }
  } catch {
    // Best-effort only: the launched runtime is now registered and ready, so
    // registration must succeed even if the lease clear is delayed/raced.
  }
}

export async function registerAgent(
  client: RedisClient,
  params: z.infer<typeof registerAgentSchema>
) {
  // ID-5: declared before register() so the registration records it. A
  // host-declared identity (stdio Claude, OpenCode, agy) always wins.
  if (params.runtime_identity) client.declareRegistrationRuntimeIdentity(runtimeIdentityFromArgument(params.runtime_identity));
  const result = await client.register(
    params.role,
    params.name,
    params.description,
    undefined,
    params.shared === undefined ? {} : { shared: params.shared }
  );
  await clearOutstandingWakeLease(client, result.name);
  return toolResult({
            status: "registered",
            name: result.name,
            session_id: result.session_id,
            role: params.role,
            description: params.description,
  });
}
