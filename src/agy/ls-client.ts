import { archiveStatus } from "../core/wake-route.js";
/**
 * Antigravity CLI (`agy`) local Language Server Connect HTTP+JSON client and
 * out-of-band `agy agentapi send-message` wake dispatcher.
 *
 * Security invariants (REQ-01, REQ-19):
 * - Rejects any non-loopback `lsAddress` before issuing HTTP requests.
 * - Classifies `404` (`gone`), `401`/`403` (`auth_failed`), and transport/5xx
 *   (`unreachable`) distinctly so the sentinel exits cleanly without probing
 *   files or environment for replacement credentials.
 * - Spawns `agy agentapi send-message` with a minimal allowlisted environment
 *   for the brief loopback HTTP call (~50-200 ms) and a hard execution bound.
 */
import { spawn } from "node:child_process";
import { validateLoopbackAddress } from "./argv.js";
import type { AgyInboxSnapshot } from "./state.js";

export type AgyRunState = "RUN_STATE_IDLE" | "RUN_STATE_RUNNING" | "RUN_STATE_CANCELLING" | (string & {});

export type GetConversationOutcome =
  | Readonly<{ kind: "ok"; archived?: boolean; runState: AgyRunState | null; projectId: string }>
  | Readonly<{ kind: "gone" }>
  | Readonly<{ kind: "auth_failed"; status: number }>
  | Readonly<{ kind: "unreachable"; message: string }>;

export type FetchLike = (url: string, init: RequestInit) => Promise<{
  status: number;
  ok: boolean;
  json: () => Promise<unknown>;
}>;

/** Classify an HTTP status + parsed JSON body from `ConversationService/GetConversation`. */
export const classifyGetConversationResponse = (
  status: number,
  body: unknown,
): GetConversationOutcome => {
  if (status === 404) {
    return Object.freeze({ kind: "gone" });
  }
  if (status === 401 || status === 403) {
    return Object.freeze({ kind: "auth_failed", status });
  }
  if (status < 200 || status >= 300) {
    return Object.freeze({ kind: "unreachable", message: `HTTP ${status}` });
  }
  const obj = typeof body === "object" && body !== null ? (body as Record<string, unknown>) : {};
  const stateObj = typeof obj.state === "object" && obj.state !== null ? (obj.state as Record<string, unknown>) : {};
  const metaObj =
    typeof obj.metadata === "object" && obj.metadata !== null ? (obj.metadata as Record<string, unknown>) : {};
  return Object.freeze({
    kind: "ok",
    ...(archiveStatus(obj) === undefined ? {} : { archived: archiveStatus(obj) }),
    runState: archiveStatus(obj) ? "RUN_STATE_ARCHIVED" : typeof stateObj.runState === "string" ? stateObj.runState : null,
    projectId: typeof metaObj.projectId === "string" ? metaObj.projectId : "",
  });
};

export const queryConversationState = async (
  lsAddress: string,
  csrfToken: string,
  conversationId: string,
  options: Readonly<{ timeoutMs?: number; fetchImpl?: FetchLike }> = {},
): Promise<GetConversationOutcome> => {
  const validated = validateLoopbackAddress(lsAddress);
  if (!validated.ok) {
    return Object.freeze({ kind: "unreachable", message: validated.error });
  }
  const fetchImpl = options.fetchImpl ?? (fetch as unknown as FetchLike);
  try {
    const response = await fetchImpl(
      `http://${validated.value}/product.v1.ConversationService/GetConversation`,
      {
        method: "POST",
        redirect: "error",
        headers: {
          "Content-Type": "application/json",
          "Connect-Protocol-Version": "1",
          "x-antigravity-csrf-token": csrfToken,
        },
        body: JSON.stringify({ conversationId }),
        signal: AbortSignal.timeout(options.timeoutMs ?? 4_000),
      },
    );
    if (response.status === 404 || response.status === 401 || response.status === 403 || !response.ok) {
      return classifyGetConversationResponse(response.status, null);
    }
    const body = await response.json();
    return classifyGetConversationResponse(response.status, body);
  } catch (error) {
    return Object.freeze({
      kind: "unreachable",
      message: error instanceof Error ? error.message : String(error),
    });
  }
};

export const formatWakeSummary = (params: Readonly<{
  mailbox: string;
  sessionId: string;
  snapshot: AgyInboxSnapshot;
}>): string => {
  const { mailbox, sessionId, snapshot } = params;
  const previews = snapshot.previews
    .map((m) => `- [${m.type}] id=${m.id} from=${m.from}: ${m.preview}`)
    .join("\n");
  const expiringNote = snapshot.expiring_claim_key
    ? `Held claim(s) approaching lease expiry (${snapshot.expiring_claim_key}): call renew_claim or finish and acknowledge_tasks promptly.`
    : "";
  return [
    `[GPTQueue Wake] Actionable work in mailbox ${JSON.stringify(mailbox)} (unclaimed=${snapshot.unclaimed}, expired_claims=${snapshot.expired_claims}, held_by_session=${snapshot.claimed_by_session}).`,
    `Pass session_id: "${sessionId}" on every gptqueue MCP tool call (claim_tasks, acknowledge_tasks, acknowledge_messages, renew_claim, send_message, list_my_claims) so calls target ${JSON.stringify(mailbox)}.`,
    expiringNote,
    previews ? `Pending messages:\n${previews}` : "",
  ]
    .filter(Boolean)
    .join("\n");
};

const CHILD_ENV_ALLOWLIST: readonly string[] = Object.freeze([
  "PATH",
  "HOME",
  "USER",
  "LOGNAME",
  "TMPDIR",
  "XDG_RUNTIME_DIR",
  "XDG_CONFIG_HOME",
  "LANG",
  "TZ",
]);

export type WakeSendParams = Readonly<{
  agyBin: string;
  lsAddress: string;
  csrfToken: string;
  projectId: string;
  conversationId: string;
  mailbox: string;
  sessionId: string;
  snapshot: AgyInboxSnapshot;
  baseEnv?: NodeJS.ProcessEnv;
  timeoutMs?: number;
}>;

export type WakeSendResult = Readonly<{
  ok: boolean;
  exitCode: number | null;
}>;

/**
 * Invoke `agy agentapi send-message` with minimal inherited environment and a
 * bounded execution timeout (REQ-19).
 */
export const sendAgyWakeMessage = async (params: WakeSendParams): Promise<WakeSendResult> => {
  const validated = validateLoopbackAddress(params.lsAddress);
  if (!validated.ok) {
    return Object.freeze({ ok: false, exitCode: null });
  }
  const base = params.baseEnv ?? process.env;
  const childEnv: NodeJS.ProcessEnv = {};
  for (const key of CHILD_ENV_ALLOWLIST) {
    if (base[key] !== undefined) childEnv[key] = base[key];
  }
  childEnv.ANTIGRAVITY_LS_ADDRESS = validated.value;
  childEnv.ANTIGRAVITY_CSRF_TOKEN = params.csrfToken;
  childEnv.ANTIGRAVITY_CONVERSATION_ID = params.conversationId;
  if (params.projectId) {
    childEnv.ANTIGRAVITY_PROJECT_ID = params.projectId;
  }

  const message = formatWakeSummary({
    mailbox: params.mailbox,
    sessionId: params.sessionId,
    snapshot: params.snapshot,
  });

  return new Promise<WakeSendResult>((resolveSend) => {
    const child = spawn(
      params.agyBin,
      ["agentapi", "send-message", `--title=GPTQueue (${params.mailbox})`, params.conversationId, message],
      {
        env: childEnv,
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    let settled = false;
    const finish = (ok: boolean, exitCode: number | null) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolveSend(Object.freeze({ ok, exitCode }));
    };
    const timer = setTimeout(() => {
      try {
        child.kill("SIGKILL");
      } catch {
        // already gone
      }
      finish(false, null);
    }, params.timeoutMs ?? 10_000);
    timer.unref?.();
    child.on("close", (code) => finish(code === 0, code));
    child.on("error", () => finish(false, null));
  });
};
