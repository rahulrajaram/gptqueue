/**
 * Maintained TypeScript bridge supervisor daemon (`gptqueue bridge-daemon`)
 * and local control client (`gptqueue bridge-client`).
 *
 * Replaces ad-hoc per-session bridge scripts with a systemd-native supervisor:
 * - Decouples stable logical mailbox identity from ephemeral PIDs and leases.
 * - Enforces explicit consenting-peer allowlists, caller authentication,
 *   owner-only `0700` state directories, and archive holds.
 * - Separates local wake acceptance from remote claim/settlement using the
 *   pure bounded state machine in `bridge-state.ts`, reconciling on startup,
 *   reconnect, inbox events, and a periodic timer.
 */
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import {
  chmodSync,
  closeSync,
  constants,
  existsSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { connect, createServer, type Server } from "node:net";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { agyRuntimeDir } from "../agy/argv.js";
import { readConversationRecord } from "../agy/state.js";
import { processAlive, readProcess, unsafeRuntimeDir } from "../claude/session-record.js";
import { SESSION_KEYS } from "../core/keys.js";
import { checkResolvedRedisUrl } from "../core/redis-url.js";
import { routeKey } from "../core/wake-route.js";
import { RedisClient } from "../mcp-server/redis-client.js";
import {
  BridgeConfigSchema,
  authorizeSocketRequest,
  evaluateReconcile,
  nextReconnectDelay,
  parsePersistedState,
  recordClaimOwned,
  recordWakeAccepted,
  releaseClaimOwned,
  renderSystemdUnit,
  transitionRemotePhase,
  wakeSenderName,
  type BridgeConfig,
  type BridgeSocketRequest,
  type BridgeState,
  type LocalHealthObservation,
  type RemoteInboxSnapshot,
} from "./bridge-state.js";

const DAEMON_USAGE = [
  "usage: gptqueue bridge-daemon --config <path> [--check | --status | --print-unit]",
  "",
  "Supervises one consenting-party GPTQueue bridge with stable identity,",
  "bounded state, automatic reconnect, and periodic reconciliation.",
].join("\n");

const CLIENT_USAGE = [
  "usage: gptqueue bridge-client --socket <path> (--caller <id> | --caller-env <VAR>) <json-request>",
  "",
  "Sends one authenticated JSON request to a local gptqueue bridge-daemon control socket.",
].join("\n");

const STATE_FILE = "state.json";
const LOCK_FILE = "bridge.lock";
const SOCKET_FILE = "control";

const ensurePrivateDir = (dir: string): void => {
  if (!existsSync(dir)) {
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    chmodSync(dir, 0o700);
  }
  const unsafe = unsafeRuntimeDir(dir, process.getuid?.());
  if (unsafe !== null) {
    throw new Error(`Unsafe bridge state_dir '${dir}': ${unsafe}`);
  }
};

const writeAtomicPrivateJson = (path: string, value: unknown): void => {
  const tmp = `${path}.tmp.${process.pid}.${randomUUID().slice(0, 8)}`;
  const flags = constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | (constants.O_NOFOLLOW ?? 0);
  const fd = openSync(tmp, flags, 0o600);
  try {
    writeFileSync(fd, `${JSON.stringify(value, null, 2)}\n`, "utf8");
  } finally {
    closeSync(fd);
  }
  chmodSync(tmp, 0o600);
  renameSync(tmp, path);
};

const readJsonIfExists = (path: string): unknown => {
  if (!existsSync(path)) return null;
  try {
    return JSON.parse(readFileSync(path, "utf8"));
  } catch {
    return null;
  }
};

type LockHandle = Readonly<{ release: () => void }>;

const acquireBridgeLock = (stateDir: string): LockHandle => {
  const lockPath = join(stateDir, LOCK_FILE);
  const selfProc = readProcess(process.pid);
  const payload = JSON.stringify({
    pid: process.pid,
    start: selfProc?.start ?? null,
    acquired_at: new Date().toISOString(),
  });
  const flags = constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | (constants.O_NOFOLLOW ?? 0);

  const tryCreate = (): boolean => {
    try {
      const fd = openSync(lockPath, flags, 0o600);
      try {
        writeFileSync(fd, `${payload}\n`, "utf8");
      } finally {
        closeSync(fd);
      }
      return true;
    } catch (error) {
      if ((error as NodeJS.ErrnoException)?.code !== "EEXIST") throw error;
      return false;
    }
  };

  if (!tryCreate()) {
    const existing = readJsonIfExists(lockPath) as { pid?: unknown; start?: unknown } | null;
    const pid = typeof existing?.pid === "number" ? existing.pid : null;
    const start = typeof existing?.start === "string" ? existing.start : undefined;
    if (pid !== null && processAlive(pid, start)) {
      throw new Error(`Bridge lock held by active process pid=${pid} (${lockPath})`);
    }
    rmSync(lockPath, { force: true });
    if (!tryCreate()) {
      throw new Error(`Bridge lock contested (${lockPath})`);
    }
  }

  let released = false;
  return Object.freeze({
    release: () => {
      if (released) return;
      released = true;
      const current = readJsonIfExists(lockPath) as { pid?: unknown } | null;
      if (current?.pid === process.pid) {
        rmSync(lockPath, { force: true });
      }
    },
  });
};

export const loadBridgeConfig = (configPath: string): BridgeConfig => {
  const raw = JSON.parse(readFileSync(configPath, "utf8")) as unknown;
  const parsed = BridgeConfigSchema.parse(raw);
  const urlCheck = checkResolvedRedisUrl(parsed.local.redis_url, process.env, "redis://127.0.0.1:6379/0");
  if (!urlCheck.ok) {
    throw new Error(`Invalid local.redis_url: ${urlCheck.reason}`);
  }
  return Object.freeze(parsed);
};

export const checkLocalEndpoint = async (
  localRedis: RedisClient,
  config: BridgeConfig,
): Promise<LocalHealthObservation> => {
  const r = localRedis.adapterConnection;
  const mailbox = config.local.mailbox;
  const [rawReg, sessionIds, wakeRoute] = await Promise.all([
    r.hget(SESSION_KEYS.registry, mailbox),
    r.smembers(SESSION_KEYS.agentSessions(mailbox)),
    r.get(routeKey(mailbox)),
  ]);

  let parsedReg: { registered_at?: string; metadata?: { working_directory?: string } } | null = null;
  if (rawReg) {
    try {
      parsedReg = JSON.parse(rawReg) as { registered_at?: string; metadata?: { working_directory?: string } };
    } catch {
      parsedReg = null;
    }
  }

  // Archive check runs before liveness so an archived session is never woken or auto-unarchived.
  if (
    wakeRoute &&
    (wakeRoute.startsWith("archived:") ||
      (parsedReg?.registered_at && wakeRoute === `archived:${parsedReg.registered_at}`))
  ) {
    return Object.freeze({ state: "archived", reason: "wake_route_archived" });
  }

  if (config.local.runtime_kind === "agy") {
    const runtimeDir = config.local.runtime_dir ?? agyRuntimeDir(process.env, process.getuid?.());
    const convId = config.local.conversation_id!;
    const conv = readConversationRecord(runtimeDir, convId);
    if (!conv) return Object.freeze({ state: "offline", reason: "agy_unattached" });
    if (conv.conversation_id !== convId || conv.mailbox !== mailbox) {
      return Object.freeze({ state: "identity_mismatch", reason: "agy_mailbox_mismatch" });
    }
    if (config.local.workspace && conv.cwd !== config.local.workspace) {
      return Object.freeze({ state: "identity_mismatch", reason: "agy_workspace_mismatch" });
    }
    if (!conv.sentinel_pid || readProcess(conv.sentinel_pid)?.start !== conv.sentinel_start) {
      return Object.freeze({ state: "offline", reason: "agy_sentinel_dead" });
    }
    if (conv.ls_pid !== null && readProcess(conv.ls_pid)?.start !== conv.ls_start) {
      return Object.freeze({ state: "offline", reason: "agy_ls_dead" });
    }
    if (!parsedReg) return Object.freeze({ state: "offline", reason: "local_unregistered" });
    if (sessionIds.length !== 1 || sessionIds[0] !== conv.session_id) {
      return Object.freeze({ state: "offline", reason: "agy_session_mismatch" });
    }
    const leaseTtl = await r.ttl(SESSION_KEYS.lease(conv.session_id));
    if (leaseTtl <= 0) return Object.freeze({ state: "offline", reason: "local_lease_expired" });
    return Object.freeze({ state: "ready", session_id: conv.session_id });
  }

  // Codex / OpenCode / generic Redis-registered agent verification.
  if (!parsedReg) return Object.freeze({ state: "offline", reason: "local_unregistered" });
  if (
    config.local.workspace &&
    parsedReg.metadata?.working_directory &&
    parsedReg.metadata.working_directory !== config.local.workspace
  ) {
    return Object.freeze({ state: "identity_mismatch", reason: "workspace_mismatch" });
  }
  const sorted = [...sessionIds].sort();
  for (const sid of sorted) {
    const ttl = await r.ttl(SESSION_KEYS.lease(sid));
    if (ttl > 0) {
      return Object.freeze({ state: "ready", session_id: sid });
    }
  }
  return Object.freeze({ state: "offline", reason: "no_active_local_lease" });
};

const defaultWakeContent = (config: BridgeConfig, socketPath: string): string => {
  if (config.remote.wake_notice_template) return config.remote.wake_notice_template;
  return [
    `Bridge mailbox ${config.remote.role_mailbox} has pending mail from consenting peer(s).`,
    `Use gptqueue bridge-client --socket ${socketPath} --caller ${config.local.caller_id} '{"op":"claim","ttl_seconds":3600}' to claim,`,
    "reply with op reply (type result or error), and acknowledge completed items with op ack.",
    "Drain until empty. Acknowledge this local wake notice without replying to it.",
  ].join(" ");
};

type RemoteRpcResponse = Record<string, unknown>;

export class BridgeSupervisor {
  private readonly localRedis: RedisClient;
  private readonly socketPath: string;
  private readonly statePath: string;
  private readonly lock: LockHandle;
  private state: BridgeState;
  private child: ChildProcess | null = null;
  private server: Server | null = null;
  private resolver: ((value: RemoteRpcResponse) => void) | null = null;
  private chain: Promise<void> = Promise.resolve();
  private reconnectTimer: NodeJS.Timeout | null = null;
  private reconcileTimer: NodeJS.Timeout | null = null;
  private backoffMs = 0;
  private closing = false;
  private lastLog = "";

  constructor(
    private readonly config: BridgeConfig,
    private readonly log: (line: string) => void = (line) => console.log(line),
  ) {
    ensurePrivateDir(config.state_dir);
    this.lock = acquireBridgeLock(config.state_dir);
    this.socketPath = join(config.state_dir, SOCKET_FILE);
    this.statePath = join(config.state_dir, STATE_FILE);
    this.localRedis = new RedisClient(null, config.local.redis_url);
    this.state = parsePersistedState(
      readJsonIfExists(this.statePath),
      config.policy.max_owned_claims,
      Date.now(),
    );
    this.persistState();
  }

  getState(): BridgeState {
    return this.state;
  }

  private emitLog(message: string): void {
    if (message !== this.lastLog) {
      this.lastLog = message;
      this.log(message);
    }
  }

  private persistState(): void {
    writeAtomicPrivateJson(this.statePath, this.state);
  }

  private serial<T>(job: () => Promise<T>): Promise<T> {
    const next = this.chain.then(job, job);
    this.chain = next.then(() => undefined, () => undefined);
    return next;
  }

  async start(): Promise<void> {
    await this.localRedis.register("both", wakeSenderName(this.config), `Bridge wake notices (${this.config.name})`, undefined, {
      shared: false,
    });
    this.startSocketServer();
    this.startRemoteChild();
    this.reconcileTimer = setInterval(() => {
      if (this.closing) return;
      if (!this.child && !this.reconnectTimer) {
        this.startRemoteChild();
      } else {
        void this.serial(() => this.reconcile());
      }
    }, this.config.policy.reconcile_interval_ms);
    this.reconcileTimer.unref();
  }

  async stop(): Promise<void> {
    if (this.closing) return;
    this.closing = true;
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    if (this.reconcileTimer) clearInterval(this.reconcileTimer);
    this.reconnectTimer = null;
    this.reconcileTimer = null;
    this.state = transitionRemotePhase(this.state, "stopped", "disconnected", Date.now());
    this.persistState();

    if (this.server) {
      await new Promise<void>((resolveClose) => {
        this.server!.close(() => resolveClose());
      });
      this.server = null;
    }
    rmSync(this.socketPath, { force: true });

    if (this.child && this.child.exitCode === null) {
      const child = this.child;
      await new Promise<void>((resolveExit) => {
        const timer = setTimeout(() => {
          try {
            child.kill("SIGKILL");
          } catch {
            // ignore
          }
          resolveExit();
        }, 4000);
        timer.unref();
        child.once("close", () => {
          clearTimeout(timer);
          resolveExit();
        });
        try {
          child.stdin?.end();
          child.kill("SIGTERM");
        } catch {
          clearTimeout(timer);
          resolveExit();
        }
      });
    }
    this.child = null;

    await this.localRedis.closeCurrentSession().catch(() => undefined);
    await this.localRedis.shutdown().catch(() => undefined);
    this.lock.release();
  }

  private startSocketServer(): void {
    rmSync(this.socketPath, { force: true });
    this.server = createServer((socket) => {
      socket.setTimeout(this.config.policy.request_timeout_ms + 5_000, () => socket.destroy());
      socket.on("error", () => undefined);
      createInterface({ input: socket }).once("line", (line) => {
        void this.handleSocketLine(line).then((response) => {
          if (!socket.destroyed) {
            socket.end(`${JSON.stringify(response)}\n`);
          }
        });
      });
    });
    this.server.listen(this.socketPath, () => {
      try {
        chmodSync(this.socketPath, 0o600);
      } catch {
        // ignore if already unlinked during shutdown
      }
    });
  }

  private async handleSocketLine(line: string): Promise<RemoteRpcResponse> {
    let envelope: { caller_id?: unknown; request?: unknown };
    try {
      envelope = JSON.parse(line) as { caller_id?: unknown; request?: unknown };
    } catch {
      return { status: "error", error: { code: "invalid_request" } };
    }
    return this.serial(() => this.handleAuthorizedRequest(envelope?.caller_id, envelope?.request));
  }

  private async handleAuthorizedRequest(
    callerId: unknown,
    rawRequest: unknown,
  ): Promise<RemoteRpcResponse> {
    // Re-evaluate live local health before authorizing any operation so restarts/archives take effect immediately.
    const localHealth = await checkLocalEndpoint(this.localRedis, this.config);
    const nowMs = Date.now();
    const refreshed = evaluateReconcile(this.state, null, localHealth, this.config, nowMs);
    this.state = refreshed.state;
    this.persistState();

    const auth = authorizeSocketRequest(callerId, rawRequest, this.state, this.config);
    if (!auth.ok) {
      return { status: "error", error: auth.error };
    }
    const req: BridgeSocketRequest = auth.value;
    if (req.op === "status") {
      return { status: "ok", bridge: this.config.name, state: this.state };
    }
    if (req.op === "claim") {
      const headResp = await this.askRemote({ op: "peek" });
      if (headResp.status !== "ok") return headResp;
      if (typeof headResp.head === "string") {
        let headMsg: { from?: unknown } | null = null;
        try {
          headMsg = JSON.parse(headResp.head) as { from?: unknown };
        } catch {
          headMsg = null;
        }
        if (typeof headMsg?.from !== "string" || !this.config.remote.allowed_peers.includes(headMsg.from)) {
          return { status: "error", error: { code: "pair_only", reason: "unrelated_head" } };
        }
      }
      const claimResp = await this.askRemote({
        op: "claim",
        ttl_seconds: req.ttl_seconds ?? 300,
      });
      if (claimResp.claimed === true && typeof claimResp.claim_id === "string" && typeof claimResp.task === "string") {
        let task: { id?: unknown; from?: unknown; to?: unknown } | null = null;
        try {
          task = JSON.parse(claimResp.task) as { id?: unknown; from?: unknown; to?: unknown };
        } catch {
          task = null;
        }
        if (
          typeof task?.id !== "string" ||
          typeof task?.from !== "string" ||
          task.to !== this.config.remote.role_mailbox ||
          !this.config.remote.allowed_peers.includes(task.from)
        ) {
          await this.askRemote({ op: "release", claim_id: claimResp.claim_id }).catch(() => undefined);
          return { status: "error", error: { code: "pair_only", reason: "claimed_peer_mismatch" } };
        }
        const owned = recordClaimOwned(
          this.state,
          claimResp.claim_id,
          task.id,
          this.config.policy.max_owned_claims,
          Date.now(),
        );
        if (!owned.ok) {
          await this.askRemote({ op: "release", claim_id: claimResp.claim_id }).catch(() => undefined);
          return { status: "error", error: { code: owned.error } };
        }
        this.state = owned.value;
        this.persistState();
        this.emitLog(`claimed task=${task.id} claim=${claimResp.claim_id}`);
      }
      return claimResp;
    }

    const remoteReq =
      req.op === "renew"
        ? { op: "renew", claim_id: req.claim_id, ttl_seconds: req.ttl_seconds ?? 300 }
        : req;
    const response = await this.askRemote(remoteReq);
    if (
      (req.op === "ack" && response.acknowledged) ||
      (req.op === "release" && response.released)
    ) {
      this.state = releaseClaimOwned(this.state, req.claim_id, Date.now());
      this.persistState();
      this.emitLog(`${req.op} confirmed claim=${req.claim_id}`);
      setTimeout(() => {
        if (!this.closing) void this.serial(() => this.reconcile());
      }, 250).unref();
    }
    return response;
  }

  private askRemote(request: Record<string, unknown>): Promise<RemoteRpcResponse> {
    return new Promise((resolveRpc) => {
      const child = this.child;
      const stdin = child?.stdin;
      if (this.closing || !child || this.state.remote_state !== "ready" || !stdin?.writable) {
        resolveRpc({ status: "error", error: { code: "remote_not_ready" } });
        return;
      }
      const timer = setTimeout(() => {
        if (this.resolver) {
          this.resolver = null;
          resolveRpc({ status: "error", error: { code: "remote_timeout" } });
          try {
            child.kill("SIGTERM");
          } catch {
            // ignore
          }
        }
      }, this.config.policy.request_timeout_ms);
      timer.unref();
      this.resolver = (value) => {
        clearTimeout(timer);
        this.resolver = null;
        resolveRpc(value);
      };
      stdin.write(`${JSON.stringify(request)}\n`);
    });
  }

  private scheduleReconnect(): void {
    if (this.closing || this.reconnectTimer) return;
    this.backoffMs = nextReconnectDelay(
      this.backoffMs,
      this.config.policy.reconnect_initial_ms,
      this.config.policy.reconnect_max_ms,
    );
    this.state = transitionRemotePhase(this.state, "reconnecting", "disconnected", Date.now());
    this.persistState();
    this.emitLog(`reconnecting_remote_in_ms=${this.backoffMs}`);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.startRemoteChild();
    }, this.backoffMs);
    this.reconnectTimer.unref();
  }

  private startRemoteChild(): void {
    if (this.closing || this.child) return;
    const [runner, ...runnerArgs] = this.config.remote.runner;
    const args = [
      ...runnerArgs,
      this.config.remote.guest_bin,
      "bridge",
      "--guest",
      this.config.remote.role_mailbox,
      this.config.remote.runtime_id,
    ];
    const child = spawn(runner!, args, { stdio: ["pipe", "pipe", "pipe"] });
    this.child = child;
    let stderrTail = "";
    child.stderr?.on("data", (chunk: Buffer) => {
      stderrTail = `${stderrTail}${chunk.toString("utf8")}`.slice(-512);
    });

    const startTimeout = setTimeout(() => {
      if (this.child === child && this.state.remote_state !== "ready") {
        try {
          child.kill("SIGTERM");
        } catch {
          // ignore
        }
      }
    }, Math.max(this.config.policy.request_timeout_ms, 15_000));
    startTimeout.unref();

    child.on("error", (error) => {
      clearTimeout(startTimeout);
      if (this.child === child) this.child = null;
      if (this.resolver) {
        const rsv = this.resolver;
        this.resolver = null;
        rsv({ status: "error", error: { code: "remote_spawn_error", message: error.message } });
      }
      if (!this.closing) {
        this.emitLog(`remote_error=${error.message}`);
        this.scheduleReconnect();
      }
    });

    child.on("close", (code) => {
      clearTimeout(startTimeout);
      if (this.child === child) this.child = null;
      if (this.resolver) {
        const rsv = this.resolver;
        this.resolver = null;
        rsv({ status: "error", error: { code: "remote_disconnected" } });
      }
      if (!this.closing) {
        this.emitLog(`remote_exited code=${String(code)} detail=${stderrTail.trim().replaceAll(/\s+/gu, " ")}`);
        this.scheduleReconnect();
      }
    });

    if (child.stdout) {
      createInterface({ input: child.stdout, crlfDelay: Infinity }).on("line", (line) => {
        let msg: RemoteRpcResponse;
        try {
          msg = JSON.parse(line) as RemoteRpcResponse;
        } catch {
          return;
        }
        if (msg.event === "ready" && msg.name === this.config.remote.role_mailbox) {
          clearTimeout(startTimeout);
          this.backoffMs = 0;
          this.state = transitionRemotePhase(this.state, "connected", "ready", Date.now());
          this.persistState();
          this.emitLog(`ready role=${this.config.remote.role_mailbox}`);
          void this.serial(() => this.reconcile());
          return;
        }
        if (msg.event === "inbox") {
          void this.serial(() => this.reconcile());
          return;
        }
        if (this.resolver) {
          this.resolver(msg);
        }
      });
    }
  }

  async reconcile(): Promise<void> {
    if (this.closing) return;
    const localHealth = await checkLocalEndpoint(this.localRedis, this.config);
    let snapshot: RemoteInboxSnapshot | null = null;
    if (this.state.remote_state === "ready") {
      const inspected = await this.askRemote({ op: "inspect" });
      if (inspected.status === "ok" && typeof inspected.depth === "number") {
        snapshot = Object.freeze({
          depth: inspected.depth,
          generation: typeof inspected.generation === "string" ? inspected.generation : null,
          oldest_timestamp: typeof inspected.oldest_timestamp === "string" ? inspected.oldest_timestamp : null,
          oldest_age_ms: typeof inspected.oldest_age_ms === "number" ? inspected.oldest_age_ms : null,
          head_sender: typeof inspected.head_sender === "string" ? inspected.head_sender : null,
          head_id: typeof inspected.head_id === "string" ? inspected.head_id : null,
          head_type: typeof inspected.head_type === "string" ? inspected.head_type : null,
          active_claims: typeof inspected.active_claims === "number" ? inspected.active_claims : 0,
          dlq_depth: typeof inspected.dlq_depth === "number" ? inspected.dlq_depth : 0,
        });
      }
    }

    const nowMs = Date.now();
    const { state: nextState, action } = evaluateReconcile(
      this.state,
      snapshot,
      localHealth,
      this.config,
      nowMs,
    );
    this.state = nextState;

    if (action.kind === "send_wake") {
      const sent = await this.localRedis.sendMessageIdempotent(
        {
          id: randomUUID(),
          type: "task",
          from: wakeSenderName(this.config),
          to: this.config.local.mailbox,
          timestamp: new Date(nowMs).toISOString(),
          payload: { content: defaultWakeContent(this.config, this.socketPath) },
        },
        action.idempotency_key,
      );
      if (sent.messageId) {
        this.state = recordWakeAccepted(
          this.state,
          {
            generation: action.generation,
            local_session_id: action.local_session_id,
            attempts: action.attempt,
            last_wake_at_ms: nowMs,
            last_message_id: sent.messageId,
          },
          nowMs,
        );
        this.emitLog(
          `wake_accepted message_id=${sent.messageId} depth=${action.depth} attempt=${action.attempt} session=${action.local_session_id}`,
        );
      }
    } else if (action.kind === "alert") {
      this.emitLog(
        `alert blocked_reason=${action.reason} depth=${action.depth} oldest_age_ms=${String(action.oldest_age_ms)} head_sender=${String(action.head_sender)}`,
      );
    } else if (this.state.blocked_reason !== "none") {
      this.emitLog(`blocked reason=${this.state.blocked_reason} depth=${this.state.pending_depth}`);
    }
    this.persistState();
  }
}

export async function bridgeDaemonMain(args: string[]): Promise<number> {
  if (args.includes("--help") || args.includes("-h")) {
    console.log(DAEMON_USAGE);
    return 0;
  }
  let configPath: string | null = null;
  let mode: "run" | "check" | "status" | "print-unit" = "run";
  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (arg === "--config") {
      configPath = args[i + 1] ?? null;
      i += 1;
    } else if (arg === "--check") {
      mode = "check";
    } else if (arg === "--status") {
      mode = "status";
    } else if (arg === "--print-unit") {
      mode = "print-unit";
    } else {
      console.error(DAEMON_USAGE);
      return 2;
    }
  }
  if (!configPath) {
    console.error(DAEMON_USAGE);
    return 2;
  }
  const absConfig = resolve(configPath);
  const config = loadBridgeConfig(absConfig);

  if (mode === "print-unit") {
    const gptqueueBin = resolve(dirname(process.argv[1] ?? "bin/gptqueue"), "gptqueue");
    process.stdout.write(renderSystemdUnit(config, process.execPath, gptqueueBin, absConfig));
    return 0;
  }

  if (mode === "status") {
    const state = readJsonIfExists(join(config.state_dir, STATE_FILE));
    console.log(JSON.stringify({ bridge: config.name, state: state ?? null }, null, 2));
    return state ? 0 : 1;
  }

  if (mode === "check") {
    const localRedis = new RedisClient(null, config.local.redis_url);
    try {
      const local = await checkLocalEndpoint(localRedis, config);
      console.log(JSON.stringify({ bridge: config.name, local }));
      return local.state === "ready" ? 0 : 1;
    } finally {
      await localRedis.shutdown().catch(() => undefined);
    }
  }

  const supervisor = new BridgeSupervisor(config);
  const shutdown = () => {
    void supervisor.stop().finally(() => process.exit(0));
  };
  process.once("SIGTERM", shutdown);
  process.once("SIGINT", shutdown);
  await supervisor.start();
  await new Promise<void>(() => undefined);
  return 0;
}

export async function bridgeClientMain(args: string[]): Promise<number> {
  if (args.includes("--help") || args.includes("-h")) {
    console.log(CLIENT_USAGE);
    return 0;
  }
  let socketPath: string | null = null;
  let callerId: string | null = null;
  let payloadRaw: string | null = null;
  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (arg === "--socket") {
      socketPath = args[i + 1] ?? null;
      i += 1;
    } else if (arg === "--caller") {
      callerId = args[i + 1] ?? null;
      i += 1;
    } else if (arg === "--caller-env") {
      const envName = args[i + 1];
      callerId = envName ? (process.env[envName] ?? null) : null;
      i += 1;
    } else if (!arg?.startsWith("-") && payloadRaw === null) {
      payloadRaw = arg ?? null;
    } else {
      console.error(CLIENT_USAGE);
      return 2;
    }
  }
  if (!socketPath || !callerId || !payloadRaw) {
    console.error(CLIENT_USAGE);
    return 2;
  }
  let request: unknown;
  try {
    request = JSON.parse(payloadRaw);
  } catch {
    console.error(JSON.stringify({ status: "error", error: { code: "invalid_json" } }));
    return 2;
  }

  return new Promise<number>((resolveExit) => {
    const sock = connect(socketPath!);
    let settled = false;
    const finish = (code: number, output?: string) => {
      if (settled) return;
      settled = true;
      if (output) process.stdout.write(`${output}\n`);
      sock.destroy();
      resolveExit(code);
    };
    sock.setTimeout(30_000, () => finish(1, JSON.stringify({ status: "error", error: { code: "client_timeout" } })));
    sock.on("error", (error) => {
      finish(1, JSON.stringify({ status: "error", error: { code: "socket_error", message: error.message } }));
    });
    sock.on("connect", () => {
      sock.write(`${JSON.stringify({ caller_id: callerId, request })}\n`);
    });
    createInterface({ input: sock }).once("line", (line) => {
      try {
        const parsed = JSON.parse(line) as { status?: string };
        finish(parsed.status === "error" ? 1 : 0, line);
      } catch {
        finish(1, line);
      }
    });
    sock.on("end", () => {
      if (!settled) finish(1, JSON.stringify({ status: "error", error: { code: "empty_response" } }));
    });
  });
}
