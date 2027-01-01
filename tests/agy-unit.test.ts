import { chmodSync, lstatSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  classifyAgyArgv,
  deriveConversationFallbackName,
  deriveDefaultAgyName,
  detectAgyWorkerAncestor,
  findAgyLanguageServerAncestor,
  isValidFixedMailboxName,
  isValidGeneratedMailboxName,
  parseCmdlineBytes,
  validateLoopbackAddress,
} from "../src/agy/argv.js";
import { parseAttachArgs } from "../src/agy/attach.js";
import { decideAgyHook, failOpenHookJson, normalizeAgyHookEvent, renderAgyHookDecision } from "../src/agy/hook.js";
import { classifyGetConversationResponse } from "../src/agy/ls-client.js";
import { prepareAgyEnvironment } from "../src/agy/mcp.js";
import { decideLsLiveness, decideSentinelWake } from "../src/agy/sentinel.js";
import {
  acquireAttachLock,
  emptyDeliveryJournal,
  ensureAgyRuntimeDir,
  readConversationRecord,
  safeConversationKey,
  writeConversationRecord,
  writeDeliveryJournal,
  type AgyConversationRecord,
  type AgyInboxSnapshot,
} from "../src/agy/state.js";
import { parseRegisteredShellOptions } from "../src/registered-shell/args.js";
// @ts-expect-error untyped .mjs module
import { REQUIRED_ENTRY_POINTS } from "../scripts/lib/runtime-release.mjs";

const tempDirs: string[] = [];
const makeTempDir = (): string => {
  const dir = mkdtempSync(join(tmpdir(), "gptq-agy-unit-"));
  chmodSync(dir, 0o700);
  tempDirs.push(dir);
  return dir;
};

afterEach(() => {
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe("AGY Go flag argv & ancestor classification", () => {
  it("parses NUL-delimited /proc cmdline buffers and Go single/double-dash flags", () => {
    expect(parseCmdlineBytes(Buffer.from("agy\0-p\0hello\0"))).toEqual(["agy", "-p", "hello"]);
    expect(classifyAgyArgv(["/usr/local/bin/agy", "--dangerously-skip-permissions"])).toEqual({
      isAgy: true,
      headless: false,
      nonChatSubcommand: false,
    });
    expect(
      classifyAgyArgv(["agy", "-project", "mcp", "-prompt-interactive", "run -p now", "-print-timeout=5s"]),
    ).toEqual({
      isAgy: true,
      headless: false,
      nonChatSubcommand: false,
    });
    for (const argv of [
      ["agy", "-p", "hi"],
      ["agy", "-p=hi"],
      ["agy", "--print", "hi"],
      ["agy", "--prompt=hi"],
    ]) {
      expect(classifyAgyArgv(argv)).toEqual({ isAgy: true, headless: true, nonChatSubcommand: false });
    }
    for (const sub of ["mcp", "agentapi", "models", "conversations"]) {
      expect(classifyAgyArgv(["agy", sub, "list"])).toEqual({
        isAgy: true,
        headless: false,
        nonChatSubcommand: true,
      });
    }
  });

  it("recognizes shared hook hosts but never walks past a nested worker", () => {
    const daemon = { pid: 201, ppid: 1, start: "55" };
    const child = { pid: 303, ppid: 201, start: "66" };
    for (const argv of [["agy", "remote-control", "serve", "--help"], ["agy", "server", "run"]]) {
      expect(detectAgyWorkerAncestor(201, () => argv, () => [daemon])).toBe(false);
      expect(findAgyLanguageServerAncestor(201, {}, () => argv, () => [daemon]))
        .toEqual({ pid: 201, startTicks: "55", sharedServer: true });
      for (const command of [["agy", "-p", "job"], ["agy", "remote-control", "start"],
        ["agy", "server", "status"], ["agy", "server", "restart"], ["agy", "agentapi", "send-message"]]) {
        const read = (pid: number) => pid === 303 ? command : argv;
        expect(detectAgyWorkerAncestor(303, read, () => [child, daemon])).toBe(true);
        expect(findAgyLanguageServerAncestor(303, {}, read, () => [child, daemon])).toBeNull();
      }
    }
  });

  it("detects headless worker ancestors vs interactive Language Server ancestors", () => {
    const fakeChain = [
      { pid: 300, ppid: 200, start: "999" },
      { pid: 200, ppid: 100, start: "888" },
    ];
    expect(
      detectAgyWorkerAncestor(
        300,
        (pid) => (pid === 200 ? ["agy", "-p", "task"] : ["bash", "-c", "echo"]),
        () => fakeChain,
      ),
    ).toBe(true);

    const ls = findAgyLanguageServerAncestor(
      300,
      {},
      (pid) => (pid === 200 ? ["agy", "--dangerously-skip-permissions"] : ["bash", "-c", "attach"]),
      () => fakeChain,
    );
    expect(ls).toEqual({ pid: 200, startTicks: "888" });
  });
});

describe("Loopback LS validation & mailbox naming (REQ-01, REQ-15, REQ-18, REQ-20)", () => {
  it("accepts loopback host:port endpoints and rejects non-loopback or malformed endpoints", () => {
    expect(validateLoopbackAddress("127.0.0.1:46575")).toEqual({ ok: true, value: "127.0.0.1:46575" });
    expect(validateLoopbackAddress("localhost:8080")).toEqual({ ok: true, value: "localhost:8080" });
    expect(validateLoopbackAddress("[::1]:9000")).toEqual({ ok: true, value: "[::1]:9000" });

    for (const bad of [
      "",
      "0.0.0.0:8080",
      "192.168.1.5:8080",
      "example.com:8080",
      "http://127.0.0.1:8080",
      "127.0.0.1:0",
      "127.0.0.1:70000",
      "127.0.0.1:8080/evil",
    ]) {
      expect(validateLoopbackAddress(bad).ok, bad).toBe(false);
    }
  });

  it("separates fixed mailbox validation from system-generated conversation fallback names (T1.6)", () => {
    expect(isValidFixedMailboxName("agy-sample-repo")).toBe(true);
    expect(isValidFixedMailboxName("system")).toBe(false);
    expect(isValidFixedMailboxName("gptqueue-system")).toBe(false);
    expect(isValidFixedMailboxName("gptqueue-shell-agy-sample-1234")).toBe(false);

    const fallback = deriveConversationFallbackName(
      "/workspace/sample-repo",
      "3b8b8bd4-6649-4879-92a2-05a03d9b45eb",
      (d) => d,
    );
    expect(fallback).toBe("gptqueue-shell-agy-sample-repo-3b8b8bd4-6649-4879-92a2-05a03d9b45eb");
    expect(isValidGeneratedMailboxName(fallback)).toBe(true);
    const generated = (id: string) => deriveConversationFallbackName("/demo", id, dir => dir);
    const ids = ["fork-a", "fork_a", "Fork-A", "x".repeat(40) + "1", "x".repeat(40) + "2"];
    expect(new Set(ids.map(generated)).size).toBe(ids.length);
    expect(ids.map(generated).every(isValidGeneratedMailboxName)).toBe(true);
    expect(deriveDefaultAgyName("/workspace/" + "x".repeat(200), (d) => d).length).toBe(124);
  });

  it("prepares multiplexed unregistered MCP environment and strips CLAUDE_* variables", () => {
    const dirty = {
      HOME: "/tmp/home",
      XDG_RUNTIME_DIR: "/run/user/1000",
      CLAUDE_SESSION_ID: "s1",
      CLAUDE_CODE_SESSION_ID: "s2",
      CLAUDE_PROJECT_DIR: "/tmp/other",
      GPTQ_CLAUDE_PID: "42",
      CLAUDE_CODE_ENTRYPOINT: "cli",
    };
    const res = prepareAgyEnvironment(dirty, "/workspace/demo-project", {
      detectWorker: () => false,
      topResolver: (d) => d,
      readNamesFile: () => {
        throw new Error("ENOENT");
      },
    });
    expect(res.mode).toBe("multiplexed");
    if (res.mode === "multiplexed") {
      expect(res.suggestedMailbox).toBe("agy-demo-project");
      expect("GPTQ_AGENT_NAME" in res.env).toBe(false);
      expect("CLAUDE_SESSION_ID" in res.env).toBe(false);
    }

    const badExplicit = prepareAgyEnvironment(
      { ...dirty, GPTQ_AGENT_NAME: "gptqueue-shell-illegal" },
      "/workspace/demo-project",
      { detectWorker: () => false },
    );
    expect(badExplicit.mode).toBe("invalid_explicit_name");
  });
});

describe("State file safety, O_NOFOLLOW symlink refusal, and attach locks (REQ-06)", () => {
  it("tries a zero-timeout lock once even if the clock advances", async () => {
    const dir = makeTempDir();
    let now = Date.now();
    const clock = vi.spyOn(Date, "now").mockImplementation(() => ++now);
    try {
      const lock = await acquireAttachLock(dir, "expiry", { timeoutMs: 0 });
      try {
        await expect(acquireAttachLock(dir, "expiry", { timeoutMs: 0 })).rejects.toThrow("Timed out");
      } finally {
        lock.release();
      }
    } finally {
      clock.mockRestore();
    }
  });

  it("creates 0700 runtime dir, writes 0600 records, and refuses symlinks or traversal keys", async () => {
    const base = makeTempDir();
    const rtDir = ensureAgyRuntimeDir({ GPTQ_AGY_RUNTIME_DIR: join(base, "rt") });
    expect(lstatSync(rtDir).mode & 0o777).toBe(0o700);
    expect(safeConversationKey("../escape")).toBeNull();
    expect(safeConversationKey("conv-001")).toBe("conv-001");

    const record: AgyConversationRecord = {
      version: 1,
      conversation_id: "conv-001",
      mailbox: "agy-demo",
      session_id: "sid-1",
      name_origin: "default",
      sentinel_pid: process.pid,
      sentinel_start: "12345",
      ls_pid: null,
      ls_start: null,
      ls_address: "127.0.0.1:40000",
      cwd: "/tmp/demo",
      started_at: "2026-12-03T00:00:00.000Z",
    };
    expect(writeConversationRecord(rtDir, record)).toBe(true);
    expect(lstatSync(join(rtDir, "conv-conv-001.json")).mode & 0o777).toBe(0o600);
    expect(readConversationRecord(rtDir, "conv-001")).toEqual(record);

    // Symlink target at journal path must be refused
    const target = join(base, "victim.json");
    writeFileSync(target, "{}", { mode: 0o600 });
    symlinkSync(target, join(rtDir, "journal-conv-symlink.json"));
    const journal = emptyDeliveryJournal("conv-symlink", "agy-demo");
    expect(writeDeliveryJournal(rtDir, journal)).toBe(false);

    // Dead-owner attach lock is reclaimed cleanly
    writeFileSync(
      join(rtDir, "attach-conv-lock.lock"),
      JSON.stringify({ pid: 999999, start: "dead", acquired_at: "2026-12-03T00:00:00Z" }),
      { mode: 0o600 },
    );
    const lock = await acquireAttachLock(rtDir, "conv-lock", { alive: () => false });
    lock.release();
  });
});

describe("Sentinel & Stop hook pure state machines (T2.3, T2.6, T3.1, T3.3, T3.4, T4.1, T4.2)", () => {
  const snapshot = (overrides: Partial<AgyInboxSnapshot> = {}): AgyInboxSnapshot => ({
    unclaimed: 1,
    wake_eligible: 1,
    claimed_by_session: 0,
    claimed_by_others: 0,
    expired_claims: 0,
    latest_event_id: "1700000000-0",
    session_claim_key: null,
    expiring_claim_key: null,
    previews: [{ id: "m1", type: "task", from: "peer", preview: "hello" }],
    ...overrides,
  });

  it("classifies 404 as single-attempt exit and 401/ECONNREFUSED as 3-attempt exit (T2.6, T4.1, T4.2)", () => {
    expect(decideLsLiveness(classifyGetConversationResponse(404, null), 0, 3)).toEqual({
      kind: "exit",
      reason: "conversation_gone",
      consecutiveFailures: 1,
    });

    const auth1 = decideLsLiveness(classifyGetConversationResponse(401, null), 0, 3);
    expect(auth1.kind).toBe("continue");
    const auth2 = decideLsLiveness(classifyGetConversationResponse(401, null), auth1.consecutiveFailures, 3);
    expect(auth2.kind).toBe("continue");
    const auth3 = decideLsLiveness(classifyGetConversationResponse(401, null), auth2.consecutiveFailures, 3);
    expect(auth3).toEqual({ kind: "exit", reason: "ls_auth_failed", consecutiveFailures: 3 });

    const down3 = decideLsLiveness({ kind: "unreachable", message: "ECONNREFUSED" }, 2, 3);
    expect(down3).toEqual({ kind: "exit", reason: "ls_unreachable", consecutiveFailures: 3 });
  });

  it("defers sentinel wake on RUN_STATE_RUNNING and RUN_STATE_CANCELLING without advancing journal (T2.3)", () => {
    const journal = emptyDeliveryJournal("cid-1", "agy-demo");
    const snap = snapshot();
    expect(decideSentinelWake(snap, journal, "RUN_STATE_RUNNING")).toEqual({ kind: "defer_busy" });
    expect(decideSentinelWake(snap, journal, "RUN_STATE_CANCELLING")).toEqual({ kind: "defer_busy" });

    const woken = decideSentinelWake(snap, journal, "RUN_STATE_IDLE", "2026-12-03T04:00:00.000Z");
    expect(woken.kind).toBe("wake");
    if (woken.kind === "wake") {
      expect(decideSentinelWake(snap, woken.nextJournal, "RUN_STATE_IDLE")).toEqual({
        kind: "already_delivered",
      });
    }
  });

  it("recognizes a second expired lease even when the number of leases stays the same", () => {
    const expired = snapshot({ wake_eligible: 0, unclaimed: 0, expired_claims: 1, expired_key: "first" });
    const first = decideSentinelWake(expired, emptyDeliveryJournal("cid", "mail"), "RUN_STATE_IDLE");
    if (first.kind !== "wake") throw new Error("expected initial wake");
    expect(decideSentinelWake(expired, first.nextJournal, "RUN_STATE_IDLE").kind).toBe("already_delivered");
    expect(decideSentinelWake({ ...expired, expired_key: "second" }, first.nextJournal, "RUN_STATE_IDLE").kind).toBe("wake");
  });

  it("enforces one-continuation-per-event on Stop and valid JSON across all hook decisions (T3.1, T3.3)", () => {
    const rec: AgyConversationRecord = {
      version: 1,
      conversation_id: "cid-1",
      mailbox: "agy-demo",
      session_id: "sid-123",
      name_origin: "default",
      sentinel_pid: 100,
      sentinel_start: "1",
      ls_pid: 99,
      ls_start: "1",
      ls_address: "127.0.0.1:40000",
      cwd: "/tmp/demo",
      started_at: "2026-12-03T00:00:00Z",
    };
    const j0 = emptyDeliveryJournal("cid-1", "agy-demo");
    const probeOk = { ok: true as const, snapshot: snapshot() };
    const quiet = snapshot({ wake_eligible: 0 });
    expect(decideSentinelWake(quiet, j0, "RUN_STATE_IDLE").kind).toBe("quiet");
    expect(decideAgyHook({ event: "stop", conversationId: "cid-1", record: rec,
      probe: { ok: true, snapshot: quiet }, journal: j0, watchPolicy: "require" }).kind).toBe("allow");

    const first = decideAgyHook({
      event: "stop",
      conversationId: "cid-1",
      record: rec,
      probe: probeOk,
      journal: j0,
      watchPolicy: "require",
    });
    expect(first.kind).toBe("continue");
    if (first.kind !== "continue") throw new Error("expected continue");
    expect(JSON.parse(renderAgyHookDecision("stop", first))).toMatchObject({ decision: "continue" });

    // Second Stop for the SAME event ID returns allow (no infinite loop!)
    const second = decideAgyHook({
      event: "stop",
      conversationId: "cid-1",
      record: rec,
      probe: probeOk,
      journal: first.nextJournal,
      watchPolicy: "require",
    });
    expect(second.kind).toBe("allow");
    expect(JSON.parse(renderAgyHookDecision("stop", second))).toEqual({ decision: "allow" });

    // Sentinel also skips wake once Stop journaled the event (T2.5)
    expect(decideSentinelWake(probeOk.snapshot, first.nextJournal, "RUN_STATE_IDLE")).toEqual({
      kind: "already_delivered",
    });

    // Fail-open JSON validity across all hook events (T3.3)
    for (const ev of ["session-start", "pre-invocation", "stop"] as const) {
      expect(() => JSON.parse(failOpenHookJson(ev))).not.toThrow();
    }
    expect(normalizeAgyHookEvent(undefined, "Stop")).toBe("stop");
    expect(normalizeAgyHookEvent(undefined, "SessionStart")).toBe("session-start");
  });

  it("satisfies static hygiene gates: no unverified stop-reentry flag, ShellClient excludes agy, REQUIRED_ENTRY_POINTS & public-repo cleanliness (T3.4, T5.1, T5.3, T5.6)", () => {
    const root = resolve(process.cwd());
    const unverifiedField = ["stop", "Hook", "Active"].join("");
    const hookSrc = readFileSync(join(root, "src/agy/hook.ts"), "utf8");
    expect(hookSrc).not.toContain(unverifiedField);

    // T5.3 + T5.4: ShellClient in registered-shell/args.ts excludes agy while reporting all supported CLI clients
    expect(() =>
      parseRegisteredShellOptions(["--client", "agy", "--redis-url", "redis://127.0.0.1:6379/0"]),
    ).toThrow(/codex, pi or agy/u);
    expect(parseAttachArgs(["--client=agy", "--name=agy-custom"])).toEqual({
      kind: "attach",
      explicitName: "agy-custom",
      redisUrl: null,
    });
    expect(parseAttachArgs(["--client=codex"]).kind).toBe("error");
    for (const option of ["--client=codex", "--bogus", "--conversation", "--detach", "--name=foo"]) {
      expect(parseAttachArgs(["--detach", option]).kind).toBe("error");
    }
    expect(parseAttachArgs(["--client=agy", "--detach"]).kind).toBe("detach");

    // T5.1: REQUIRED_ENTRY_POINTS ships all three AGY binaries
    expect(REQUIRED_ENTRY_POINTS).toEqual(
      expect.arrayContaining(["gptqueue-agy-mcp", "gptqueue-agy-hook", "gptqueue-agy-attach"]),
    );

    // T5.6: Public-repo cleanliness across src/agy, bin/gptqueue-agy-*, and docs/AGY_INTEGRATION.md
    const filesToScan = [
      ...readdirSync(join(root, "src/agy")).map((f) => join(root, "src/agy", f)),
      join(root, "bin/gptqueue-agy-mcp"),
      join(root, "bin/gptqueue-agy-hook"),
      join(root, "bin/gptqueue-agy-attach"),
      join(root, "docs/AGY_INTEGRATION.md"),
    ];
    // Read blocklist dynamically from ~/.agents/projects.toml if present without embedding internal names in tracked test code!
    const home = process.env.HOME || "";
    const registryPath = join(home, ".agents", "projects.toml");
    let internalNames: string[] = [];
    try {
      const toml = readFileSync(registryPath, "utf8");
      const blocks = toml.split(/^\s*\[/mu);
      for (const block of blocks) {
        if (/visibility\s*=\s*"internal"/u.test(block)) {
          const nameMatch = /name\s*=\s*"([^"]+)"/u.exec(block);
          if (nameMatch?.[1] && nameMatch[1].length >= 4) {
            internalNames.push(nameMatch[1].toLowerCase());
          }
        }
      }
    } catch {
      // registry absent in external CI; skip host-local check
    }
    for (const filePath of filesToScan) {
      const lower = readFileSync(filePath, "utf8").toLowerCase();
      for (const term of internalNames) {
        expect(lower, `file ${filePath} must not mention internal project`).not.toContain(term);
      }
    }
  });
});

it("keeps an archived AGY owner quiet even when its run state says idle", () => {
  const snapshot = classifyGetConversationResponse(200, {
    metadata: { isArchived: true }, state: { runState: "RUN_STATE_IDLE" },
  });
  expect(snapshot).toMatchObject({ kind: "ok", archived: true, runState: "RUN_STATE_ARCHIVED" });
  expect(decideLsLiveness(snapshot, 0)).toMatchObject({ runState: "RUN_STATE_ARCHIVED" });
});
