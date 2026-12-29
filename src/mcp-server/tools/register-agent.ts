import { interactiveMetadata, isDiscoveryDirectory } from "../../core/agent-discovery.js";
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
import type { RegistrationRuntimeIdentity } from "../redis-client.js";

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
    .min(1, `Agent name must have ${AGENT_NAME_RULE}.`)
    .refine(
      (value) => AGENT_NAME_PATTERN.test(value),
      `Agent name must have ${AGENT_NAME_RULE}.`
    )
    .describe(
      "Use your assigned name or choose a unique role name with a fresh suffix. Never borrow another conversation's mailbox."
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
      "Optional stable identity of the runtime behind this client. After a restart, a fresh registration under the same name with the same runtime_identity can still answer (result/error) tasks received before the restart; a different one is refused with RECIPIENT_REGISTRATION_CHANGED. Not a secret or credential and never proof of sender; it can never match a host-declared runtime, and is ignored when the host declared one. Persists for later calls on this connection."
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

/**
 * Private host channel: the request `_meta` key under which the daemon-mode
 * thin client sends the Claude runtime identity it would declare in direct
 * mode. Not part of the tool's input schema, so not model-visible.
 */
export const RUNTIME_IDENTITY_META_KEY = "gptqueue/runtime_identity";
// Discovery is advisory. A workspace alone must never confer reply continuity.
export const CLAUDE_DIRECTORY_META_KEY = "gptqueue/claude_directory";
export const channelClaudeDirectory = (meta: Record<string, unknown> | undefined): string | undefined => {
  const cwd = meta?.[CLAUDE_DIRECTORY_META_KEY];
  return isDiscoveryDirectory(cwd) && cwd.length <= RUNTIME_WORKING_DIRECTORY_MAX &&
    RUNTIME_WORKING_DIRECTORY_PATTERN.test(cwd) ? cwd : undefined;
};

/**
 * The host-channel identity in a register_agent request's `_meta`, or
 * undefined. Only a valid `claude` identity is accepted (the only host that
 * uses the channel); anything else is ignored and logged, never an error.
 */
export function channelRuntimeIdentity(meta: Record<string, unknown> | undefined): RegistrationRuntimeIdentity | undefined {
  const raw = meta?.[RUNTIME_IDENTITY_META_KEY];
  if (raw === undefined) return undefined;
  const parsed = runtimeIdentitySchema.safeParse(raw);
  if (!parsed.success || parsed.data.client !== "claude") {
    process.stderr.write(`${JSON.stringify({ event: "runtime_identity_channel_ignored", reason: parsed.success ? "client_not_claude" : "invalid" })}\n`);
    return undefined;
  }
  return Object.freeze({ identity: runtimeIdentityFromArgument(parsed.data, false), source: "channel" as const });
}

export async function registerAgent(
  client: RedisClient,
  params: z.infer<typeof registerAgentSchema>,
  channel?: RegistrationRuntimeIdentity,
  claudeDirectory?: string
) {
  // ID-5: adopted once the registration is published (RedisClient.register).
  // Precedence: in-process host > host channel > the caller's argument, which
  // is namespaced so it can never equal a host-declared runtime.
  const supplied = params.runtime_identity
    ? Object.freeze({ identity: runtimeIdentityFromArgument(params.runtime_identity, true), source: "registration" as const })
    : undefined;
  if (channel && supplied) {
    process.stderr.write(`${JSON.stringify({ event: "runtime_identity_ignored", reason: "channel_declared", client: supplied.identity.client })}\n`);
  }
  const runtimeIdentity = channel ?? supplied;
  const directory = channel?.identity.client === "claude" ? channel.identity.workingDirectory || claudeDirectory : claudeDirectory;
  const result = await client.register(
    params.role,
    params.name,
    params.description,
    directory ? interactiveMetadata("claude", directory, params.name) : undefined,
    {
      ...(params.shared === undefined ? {} : { shared: params.shared }),
      ...(runtimeIdentity ? { runtimeIdentity } : {}),
    }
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
