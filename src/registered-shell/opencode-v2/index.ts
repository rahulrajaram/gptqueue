import { resolve, isAbsolute } from "node:path";
import { z } from "zod";
import { createOpenCodePlugin, OpenCodeSessionLookupError, type OpenCodeNativeClient } from "../opencode-plugin-factory.js";
import { parseRedisSocketUrl } from "../../core/redis-socket-url.js";
import { createOpenCodeV2RuntimePort, type OpenCodeV2SessionApi } from "./runtime-port.js";

const nativeSession = z.object({ parentID: z.string().nullable().optional(), id: z.string().min(1), location: z.object({ directory: z.string() }) });
const BOOTSTRAP_LIMIT = 32;
const CONTEXT_SCOPE = "OpenCode V2 session does not belong to this plugin location";
class OpenCodeSessionLocationError extends OpenCodeSessionLookupError {}

type V2Tool = Readonly<{
  name: string;
  description: string;
  input: object;
  execute(input: unknown, context: { sessionID: string; signal: AbortSignal }): Promise<{ content: string }>;
}>;

export interface OpenCodeV2Context {
  readonly app?: { version: string };
  readonly location: { directory: string };
  readonly options: Readonly<Record<string, unknown>>;
  readonly session: OpenCodeV2SessionApi & {
    hook(name: "context", handler: (input: { sessionID: string; system: string[] }) => Promise<void>): Promise<unknown>;
  };
  readonly event: {
    subscribe(input: { types: string[]; signal: AbortSignal }): AsyncIterable<unknown>;
  };
  readonly tool: {
    transform(register: (editor: { add(tool: V2Tool): void }) => void): Promise<unknown>;
  };
}

const redisEndpoint = (value: unknown): string => {
  if (typeof value !== "string" || !value) throw new Error("GPTQueue OpenCode V2 options.redisUrl is required");
  if (parseRedisSocketUrl(value)) return value;
  let endpoint: URL | undefined;
  try { endpoint = new URL(value); } catch { /* The shared validation below reports invalid endpoints. */ }
  if (!endpoint?.hostname || !["redis:", "rediss:"].includes(endpoint.protocol) ||
      endpoint.search || endpoint.hash || !/^\/(?:[0-9]+)?$/u.test(endpoint.pathname || "/")) {
    throw new Error("GPTQueue OpenCode V2 options.redisUrl must name a Redis endpoint");
  }
  return value;
};

const textEnvelope = z.object({
  content: z.tuple([z.object({ type: z.literal("text"), text: z.string() })]),
});

const unwrapToolOutput = (output: string): string => {
  try {
    const envelope = textEnvelope.safeParse(JSON.parse(output));
    return envelope.success ? envelope.data.content[0].text : output;
  } catch {
    return output;
  }
};

const unsupportedWake = async (): Promise<never> => {
  throw new Error("OpenCode V2 native wake is unqualified");
};

export const setupOpenCodeV2 = async (ctx: OpenCodeV2Context): Promise<() => Promise<void>> => {
  const redisUrl = redisEndpoint(ctx.options.redisUrl);
  const enrollment = z.array(z.string().regex(/^ses_[a-zA-Z0-9]+$/u)).max(BOOTSTRAP_LIMIT)
    .safeParse(ctx.options.wakeSessionIds ?? []);
  const wakeSessionIds = enrollment.success && (!enrollment.data.length || ctx.app?.version === "2.4.2") ? enrollment.data : [];
  if (!enrollment.success || ((enrollment.data.length || ctx.options.wakeNewSessions === true) && ctx.app?.version !== "2.4.2")) {
    console.error(`[gptqueue] OpenCode V2 wake disabled; using tools only: ${!enrollment.success ? "malformed wakeSessionIds" : "native wake requires the qualified 2.4.2 host"}`);
  }
  // Native wake is opt-in per host. Never enroll historical sessions
  // simply because a tool, history view or context transform references them.
  const auto = ctx.options.wakeNewSessions === true && enrollment.success &&
    ctx.app?.version === "2.4.2" && process.env.GPTQUEUE_WORKER !== "1";
  // Eligibility follows verified native creation until deletion. A failed
  // bind has no idle listener but a later hook must still be able to retry.
  const fresh = new Set<string>();
  // Tool and context callbacks can outpace the creation handler. Every
  // validated lookup must see the creation marker before binding a backend.
  const creating = new Set<string>();
  // After the automatic retry budget, permit the next native event to
  // retry a bounded number of unverified creations. This grants no wake
  // ownership until the directory and parent have both been validated.
  const suspended = new Set<string>();
  const pending = (id: string) => creating.has(id) || suspended.has(id);
  const forget = (id: string) => { creating.delete(id); suspended.delete(id); };
  const enrolled = (id: string) => wakeSessionIds.includes(id) || fresh.has(id);
  const probeBudget = (value: unknown, fallback: number) => z.number().int().min(1).max(5_000).catch(fallback).parse(value);
  const idleProbeMs = probeBudget(ctx.options.wakeIdleProbeMs, 250);
  const idleReprobeMs = Math.max(idleProbeMs, probeBudget(ctx.options.wakeIdleReprobeMs, 1_000));
  const acceptedIdleTicks = z.number().int().min(1).max(100).catch(3).parse(ctx.options.wakeAcceptedIdleTicks);
  const interruptedUntil = new Map<string, number>();
  if (!isAbsolute(ctx.location.directory)) throw new Error(CONTEXT_SCOPE);
  const directory = resolve(ctx.location.directory);
  const readSession = async (sessionID: string, signal?: AbortSignal) => {
    let raw: unknown;
    try { raw = await ctx.session.get({ sessionID }, { signal }); }
    catch (error) {
      const failure = error as { name?: string; _tag?: string; status?: number; statusCode?: number; response?: { status?: number } } | undefined;
      if (failure?.name === "NotFoundError" || failure?._tag === "Session.NotFoundError" ||
        failure?.status === 404 || failure?.statusCode === 404 || failure?.response?.status === 404) {
        throw new OpenCodeSessionLookupError("native session not found");
      }
      throw error;
    }
    const parsed = nativeSession.safeParse(raw);
    if (!parsed.success) throw new OpenCodeSessionLookupError("invalid native session record");
    const session = parsed.data;
    if (session.id !== sessionID || !isAbsolute(session.location.directory) || resolve(session.location.directory) !== directory) {
      throw new OpenCodeSessionLocationError(CONTEXT_SCOPE);
    }
    if (pending(sessionID)) {
      forget(sessionID);
      if (session.parentID == null) fresh.add(sessionID);
    }
    return { id: session.id, directory, parent: session.parentID };
  };
  // Only ownership operations use the legacy facade; wake uses the native V2 port.
  const client: OpenCodeNativeClient = { session: {
    get: (options) => readSession(options.path.id, options.signal),
    // Historical sessions are not auto-enrolled at cutover. Only exact explicit
    // IDs bootstrap; tools and context hooks continue to bind other sessions on demand.
    status: unsupportedWake,
    messages: unsupportedWake,
    promptAsync: unsupportedWake,
  } };
  const hooks = createOpenCodePlugin({ client, directory }, {
    redisUrl,
    needsSessionValidation: pending,
    onBindingAbandoned: (id, reason) => {
      if (reason === "rejected") {
        fresh.delete(id);
        interruptedUntil.delete(id);
      }
      const retryable = reason === "exhausted" && pending(id);
      forget(id);
      if (retryable) {
        if (suspended.size >= BOOTSTRAP_LIMIT) suspended.delete(suspended.values().next().value!);
        suspended.add(id);
      }
    },
    bootstrapLimit: BOOTSTRAP_LIMIT,
    bootstrapSessionIds: wakeSessionIds,
    runtimeOptions: { acceptedIdleTicks },
    activationUnavailableReason: ({ sessionID }) => enrolled(sessionID) ? undefined : "v2_wake_not_enabled",
    runtimePort: (_client, identity) => createOpenCodeV2RuntimePort(ctx.session, identity, async (signal) => {
      const session = await readSession(identity.sessionID, signal);
      return { runtime_id: session.id, working_directory: session.directory };
    }, { idleProbeMs, idleReprobeMs, interruptedUntil: () => interruptedUntil.get(identity.sessionID) ?? 0 }),
  });
  const stop = new AbortController();
  let disposal: Promise<void> | undefined;
  const dispose = () => { stop.abort(); creating.clear(); suspended.clear(); return disposal ??= hooks.dispose(); };
  try {
    // Subscribe before awaiting the host's tool and context registration.
    // Otherwise a session opened during setup can miss its creation event.
    const eventTypes = ["session.created", "session.deleted", ...(auto || wakeSessionIds.length ? ["session.execution.succeeded",
      "session.execution.failed", "session.execution.interrupted"] : [])];
    const events = ctx.event.subscribe({ types: [...eventTypes], signal: stop.signal });
    void (async () => {
      const schema = z.object({
        type: z.string(),
        data: z.object({ sessionID: z.string().min(1) }),
      });
      for await (const raw of events) {
        if (stop.signal.aborted) return;
        const event = schema.safeParse(raw);
        if (!event.success) continue;
        const id = event.data.data.sessionID;
        try {
          if (suspended.has(id) && event.data.type.startsWith("session.execution.")) {
            await hooks["chat.message"]({ sessionID: id });
            if (stop.signal.aborted) return;
          }
          if (event.data.type === "session.created") {
            if (auto && /^ses_[a-zA-Z0-9]+$/u.test(id)) creating.add(id);
            try {
              await readSession(id, stop.signal);
            } catch (error) {
              if (error instanceof OpenCodeSessionLookupError) {
                forget(id);
                if (error instanceof OpenCodeSessionLocationError) continue;
                throw error;
              }
              // Keep the marker for the factory's validated lookup and its
              // bounded deferred retries. Never enroll on an unverified ID.
              if (stop.signal.aborted) return;
              if (!creating.has(id)) throw error;
            }
            if (stop.signal.aborted) return;
            await hooks["chat.message"]({ sessionID: id });
          } else if (event.data.type === "session.deleted") {
            forget(id);
            fresh.delete(id);
            interruptedUntil.delete(id);
            await hooks.event({ event: { type: "session.deleted", properties: { info: { id, directory } } } });
          } else if (enrolled(id) && event.data.type === "session.execution.interrupted") {
            interruptedUntil.set(id, Date.now() + 60_000);
          } else if (enrolled(id) && ["session.execution.succeeded", "session.execution.failed"].includes(event.data.type)) {
            await hooks.event({ event: { type: "session.idle", properties: { sessionID: id } } });
          }
        } catch (error) {
          console.error(`[gptqueue] OpenCode V2 ${event.data.type} handler failed for ${JSON.stringify(id)}: ${error instanceof Error ? error.message : String(error)}`);
        }
      }
    })().catch(() => undefined).finally(async () => {
      if (stop.signal.aborted) return;
      console.error("[gptqueue] OpenCode V2 session event subscription stopped; reload the plugin");
      // Missing lifecycle events must not leave enrolled wake owners alive.
      if (auto || wakeSessionIds.length) await dispose().catch(() => {
        console.error("[gptqueue] OpenCode V2 wake cleanup failed");
      });
    });
    await ctx.tool.transform((editor) => {
      for (const [name, tool] of Object.entries(hooks.tool)) {
        const schema = z.toJSONSchema(z.object(tool.args), { io: "input" });
        editor.add({ name, description: tool.description, input: schema, execute: async (input, context) => {
          const session = await readSession(context.sessionID, context.signal);
          const args = z.record(z.string(), z.unknown()).parse(input);
          const result = await tool.execute(args, { sessionID: session.id, directory, abort: context.signal });
          return { content: unwrapToolOutput(typeof result === "string" ? result : result.output) };
        } });
      }
    });
    stop.signal.throwIfAborted();
    await ctx.session.hook("context", async (event) => {
      const session = await readSession(event.sessionID, stop.signal).catch(() => undefined);
      if (session) await hooks["experimental.chat.system.transform"]({ sessionID: session.id }, event);
    });
    stop.signal.throwIfAborted();
    return dispose;
  } catch (error) {
    await dispose();
    throw error;
  }
};

export default { id: "gptqueue", setup: setupOpenCodeV2 };
