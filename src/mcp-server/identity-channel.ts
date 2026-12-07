/**
 * Private identity channel between a daemon session and its thin client.
 *
 * Why this exists: the thin client used to GUESS its identity from tool result
 * payloads (register_agent's name, claim.actor_id). That misses an empty claim,
 * a rebind through a non-claim tool, and a successful unregister, and it can
 * clear the wrong state on an unrelated error. The authoritative signal already
 * exists inside the daemon: `RedisClient.onIdentityChange(observer)`, fired by
 * register / reconnectSession (rebind) / adoptIdentity / close / unregister.
 * This channel relays exactly those transitions to the client that owns the
 * session.
 *
 * Properties required by review:
 *   - No model-visible tool is added: it rides MCP notifications.
 *   - No public tool result shape changes: notifications are a separate stream,
 *     and nothing is attached to tool results (no `_meta` to strip).
 *   - Opt-in per session: the client sends `gptqueue/identity/subscribe`.
 *   - Only the subscribing session's OWN identity is sent, so no other actor's
 *     session id is disclosed.
 *   - Ordering: every notification carries a monotonically increasing
 *     `generation`; a consumer ignores anything not newer than what it has.
 */

import { z } from "zod";

export const IDENTITY_METHOD = "gptqueue/identity";
export const IDENTITY_SUBSCRIBE_METHOD = "gptqueue/identity/subscribe";

/** Envelope of one identity transition. `session_id` is this session's own id. */
export type IdentityNotification = Readonly<{
  name: string | null;
  session_id: string | null;
  generation: number;
}>;

/** Schema used only so the SDK can key the handler by its `method` literal. */
export const identityNotificationSchema = z.object({
  method: z.literal(IDENTITY_METHOD),
  params: z.object({
    name: z.string().nullable(),
    session_id: z.string().nullable(),
    generation: z.number().int().nonnegative(),
  }),
});

/** Schema for the client's opt-in. */
export const identitySubscribeSchema = z.object({
  method: z.literal(IDENTITY_SUBSCRIBE_METHOD),
});

/** The minimum surface this channel needs from an MCP Protocol (server or client). */
export interface IdentityChannelProtocol {
  notification(notification: never, options?: never): Promise<void>;
  setNotificationHandler(schema: never, handler: (notification: never) => void): void;
}

/**
 * Narrow the SDK's notification API. Both sides accept a custom notification
 * envelope; the cast is confined to this adapter so no `any` leaks into the
 * call sites.
 */
export interface IdentityChannel {
  sendIdentity(identity: Omit<IdentityNotification, "generation">): void;
  onIdentity(handler: (identity: IdentityNotification) => void): void;
}

/** Server side: relay this session's identity transitions to its client. */
export function createServerIdentityChannel(
  protocol: IdentityChannelProtocol,
  currentIdentity: () => Omit<IdentityNotification, "generation">
): IdentityChannel {
  let generation = 0;
  let subscribed = false;
  const send = (identity: Omit<IdentityNotification, "generation">) => {
    if (!subscribed) return;
    generation += 1;
    const params: IdentityNotification = { ...identity, generation };
    void (protocol.notification as unknown as (n: { method: string; params: IdentityNotification }) => Promise<void>)({
      method: IDENTITY_METHOD,
      params,
    }).catch(() => {});
  };
  (protocol.setNotificationHandler as unknown as (s: unknown, h: () => void) => void)(identitySubscribeSchema, () => {
    subscribed = true;
    // Send the identity in effect at subscription time at once, so a client that
    // subscribed after the registration (or after a rebind) is still correct.
    send(currentIdentity());
  });
  return {
    sendIdentity: send,
    onIdentity: () => { throw new Error("server channel does not receive identity"); },
  };
}

/** Client side: receive identity transitions for this session. */
export function createClientIdentityChannel(protocol: IdentityChannelProtocol): IdentityChannel {
  let handler: ((identity: IdentityNotification) => void) | null = null;
  (protocol.setNotificationHandler as unknown as (s: unknown, h: (n: never) => void) => void)(identityNotificationSchema, (notification: never) => {
    const params = (notification as { params?: IdentityNotification }).params;
    if (params && handler) handler(params);
  });
  return {
    sendIdentity: () => { throw new Error("client channel does not publish identity"); },
    onIdentity: (next) => { handler = next; },
  };
}
