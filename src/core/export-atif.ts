import { randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { z } from "zod";
import { VERSION } from "../version.js";
import { discoveryClients } from "./agent-discovery.js";

const client = z.enum(discoveryClients);
const time = z.string().datetime({ offset: true });
const id = z.string().min(1);
const base = z.object({ schema_version: z.literal(1), timestamp: time, client });
const lifecycle = base.extend({
  agent_name: id, pid: z.number().int().positive(),
  event: z.enum(["startup_started", "registration_complete", "transport_connected", "mcp_initialized",
    "startup_failed", "shutdown_started", "shutdown_complete", "shutdown_failed", "native_binding_started",
    "native_binding_ready", "native_binding_unavailable", "native_binding_retrying", "native_binding_stopped"]),
  code: z.enum(["invalid_inventory", "ambiguous_ownership", "probe_unavailable", "no_unique_owned_thread",
    "daemon_unavailable", "bind_failed", "adoption_refused", "bound", "timeout", "aborted",
    "operation_failed", "unknown_error"]).optional().catch(undefined),
  reason: z.enum(["caller_abort", "transport_closed", "explicit_close", "startup_failed", "runtime_closed"]).optional().catch(undefined),
});
const hook = base.extend({
  session_id: id,
  event: z.enum(["hook_binding_started", "hook_binding_attempt", "hook_binding_outcome", "hook_exit", "turn_state_unrecorded"]),
  outcome: z.enum(["ready", "not_ready", "legacy_connection_requires_reconnect", "timeout", "transport_error",
    "awaiting_adoption", "invalid_hook_input"]).optional(),
  cause: z.enum(["socket_missing", "connection_refused", "permission_denied", "disconnected", "unknown_transport",
    "rpc_rejected", "rpc_timeout", "handshake_failed"]).optional(),
  terminal: z.boolean().optional(),
});
const audit = z.object({
  schema_version: z.literal(1), truncated: z.literal(false),
  coverage: z.enum(["complete", "incomplete", "unknown"]),
  events: z.array(z.object({ runtime: z.enum([...discoveryClients, "generic", "unknown"]), session_tag: id, via: z.enum(["register", "adoption"]), at: time })).min(1),
});

const parseEvents = (input: string) => {
  let document: unknown;
  try { document = JSON.parse(input); } catch { /* JSONL is validated one record at a time below. */ }
  const report = audit.safeParse(document);
  if (report.success) {
    const { events, coverage } = report.data;
    return events.map(({ runtime, session_tag, via, at }) => ({
      key: JSON.stringify(["audit", runtime, session_tag]), runtime, timestamp: at,
      message: `GPTQueue registration audit: ${via} (coverage ${coverage})`,
    }));
  }
  return input.trim().split(/\r?\n/u).map(line => {
    const event = z.union([hook, lifecycle]).parse(JSON.parse(line));
    const { client: runtime, timestamp } = event;
    if ("session_id" in event) {
      const detail = [event.event, event.outcome, event.cause,
        event.terminal === undefined ? undefined : event.terminal ? "final" : "retrying"].filter(Boolean);
      return { key: JSON.stringify(["hook", runtime, event.session_id]), runtime, timestamp,
        message: `GPTQueue ${detail.join(" ")}` };
    }
    return { startup: event.event === "startup_started", key: JSON.stringify(["shell", runtime, event.agent_name, event.pid]), runtime, timestamp,
      message: ["GPTQueue", event.event, event.code, event.reason].filter(Boolean).join(" ") };
  });
};

/** Scope keys stay local. Only validated enum values and normalized timestamps leave the exporter. */
export const exportAtif = (input: string) => {
  const events = parseEvents(input);
  const first = events[0];
  if (!first || events.some(e => e.key !== first.key) ||
      events.filter(e => "startup" in e && e.startup).length > 1) {
    throw new Error("Expected one GPTQueue session");
  }
  return {
    schema_version: "ATIF-v1.8", session_id: randomUUID(),
    agent: { name: `gptqueue-${first.runtime}`, version: VERSION },
    steps: events.sort((a, b) => Date.parse(a.timestamp) - Date.parse(b.timestamp))
      .map(({ timestamp, message }, index) => ({
        step_id: index + 1, source: "system", timestamp: new Date(timestamp).toISOString(), message,
      })),
  };
};

export const exportAtifMain = async (args: string[]): Promise<number> => {
  const usage = "usage: gptqueue export-atif <lifecycle.jsonl|hook.jsonl|registrations.json|->";
  if (args.length !== 1 || args[0] === "--help") {
    process.stderr.write(usage + "\n");
    return args.length === 1 && args[0] === "--help" ? 0 : 2;
  }
  try {
    const source = args[0] === "-" ? process.stdin : createReadStream(args[0]!);
    let input = "";
    for await (const chunk of source.setEncoding("utf8")) {
      input += chunk;
      if (input.length > 8_000_000) throw new Error("Input too large");
    }
    await new Promise<void>((resolve, reject) => process.stdout.write(
      JSON.stringify(exportAtif(input), null, 2) + "\n", error => error ? reject(error) : resolve()));
    return 0;
  } catch {
    process.stderr.write("Expected one readable GPTQueue session (JSONL or untruncated registration report, up to 8M characters).\n");
    return 2;
  }
};
