import { resolve, isAbsolute } from "node:path";
import { z } from "zod";
import { createOpenCodePlugin, type OpenCodeNativeClient } from "../opencode-plugin-factory.js";
import { parseRedisSocketUrl } from "../../core/redis-socket-url.js";
import { createOpenCodeV2RuntimePort, type OpenCodeV2SessionApi } from "./runtime-port.js";

const nativeSession = z.object({ id: z.string().min(1), location: z.object({ directory: z.string() }) });
const BOOTSTRAP_LIMIT = 32;
const CONTEXT_SCOPE = "OpenCode V2 session does not belong to this plugin location";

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
    list(input: { directory: string; limit: number }): Promise<unknown>;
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
  const wakeSessionIds = z.array(z.string().regex(/^ses_[a-zA-Z0-9]+$/u)).max(BOOTSTRAP_LIMIT)
    .parse(ctx.options.wakeSessionIds ?? []);
  if (wakeSessionIds.length && ctx.app?.version !== "2.4.2") {
    throw new Error("GPTQueue OpenCode V2 native wake requires the qualified 2.4.2 host");
  }
  if (!isAbsolute(ctx.location.directory)) throw new Error(CONTEXT_SCOPE);
  const directory = resolve(ctx.location.directory);
  const readSession = async (sessionID: string, signal?: AbortSignal) => {
    const session = nativeSession.parse(await ctx.session.get({ sessionID }, { signal }));
    if (session.id !== sessionID || !isAbsolute(session.location.directory) || resolve(session.location.directory) !== directory) {
      throw new Error(CONTEXT_SCOPE);
    }
    return { id: session.id, directory };
  };
  // Only ownership operations use the legacy facade; wake uses the native V2 port.
  const client: OpenCodeNativeClient = { session: {
    get: (options) => readSession(options.path.id, options.signal),
    // Historical sessions are not auto-enrolled at cutover. Only exact explicit
    // IDs bootstrap; tools and context hooks continue to bind other sessions on demand.
    list: async () => (await Promise.all(wakeSessionIds.map((id) => readSession(id).catch(() => undefined))))
      .filter((entry) => entry !== undefined),
    status: unsupportedWake,
    messages: unsupportedWake,
    promptAsync: unsupportedWake,
  } };
  const hooks = createOpenCodePlugin({ client, directory }, {
    redisUrl,
    bootstrapLimit: BOOTSTRAP_LIMIT,
    activationUnavailableReason: ({ sessionID }) => wakeSessionIds.includes(sessionID) ? undefined : "v2_wake_not_enabled",
    runtimePort: (_client, identity) => createOpenCodeV2RuntimePort(ctx.session, identity, async (signal) => {
      const session = await readSession(identity.sessionID, signal);
      return { runtime_id: session.id, working_directory: session.directory };
    }),
  });
  const stop = new AbortController();
  let disposal: Promise<void> | undefined;
  const dispose = () => { stop.abort(); return disposal ??= hooks.dispose(); };
  try {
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
    await ctx.session.hook("context", async (event) => {
      const session = await readSession(event.sessionID, stop.signal).catch(() => undefined);
      if (session) await hooks["experimental.chat.system.transform"]({ sessionID: session.id }, event);
    });
    const eventTypes = ["session.created", "session.deleted", "session.execution.succeeded",
      "session.execution.failed", "session.execution.interrupted"] as const;
    const events = ctx.event.subscribe({ types: [...eventTypes], signal: stop.signal });
    void (async () => {
      const schema = z.object({
        type: z.enum(eventTypes),
        data: z.object({ sessionID: z.string().min(1) }),
      });
      for await (const raw of events) {
        if (stop.signal.aborted) return;
        const event = schema.safeParse(raw);
        if (!event.success) continue;
        const id = event.data.data.sessionID;
        if (event.data.type === "session.created") {
          const session = await readSession(id, stop.signal).catch(() => undefined);
          if (session) await hooks["chat.message"]({ sessionID: session.id });
        } else if (event.data.type === "session.deleted") {
          await hooks.event({ event: { type: "session.deleted", properties: { info: { id, directory } } } });
        } else {
          await hooks.event({ event: { type: "session.idle", properties: { sessionID: id } } });
        }
      }
    })().catch(() => undefined).finally(async () => {
      if (stop.signal.aborted) return;
      console.error("[gptqueue] OpenCode V2 session event subscription stopped; reload the plugin");
      // Missing lifecycle events must not leave enrolled wake owners alive.
      if (wakeSessionIds.length) await dispose().catch(() => {
        console.error("[gptqueue] OpenCode V2 wake cleanup failed");
      });
    });
    return dispose;
  } catch (error) {
    await dispose();
    throw error;
  }
};

export default { id: "gptqueue", setup: setupOpenCodeV2 };
