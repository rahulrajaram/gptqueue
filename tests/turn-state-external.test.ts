/** External turn state (an observer for runtimes without hooks) and the gptqueue-turn-state CLI. */
import { testRedisUrl, privateRedisEnv } from "./helpers/test-redis.js";
import { randomUUID } from "node:crypto";
import { spawnSync } from "node:child_process";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { admitBusyMarker, admitTurnState, applyTurnReport, TurnStateStore, type BusyMarker, type TurnReport, type TurnState } from "../src/core/turn-state.js";
import { parseTurnStateArgs } from "../src/core/turn-state-cli.js";
import { deriveDormancy } from "../src/core/watchdog-dormant.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import { assertPrivateTestRedis } from "./helpers/redis-test-utils.js";

const REDIS_URL = testRedisUrl();
assertPrivateTestRedis(REDIS_URL, "turn-state-external");

const T = (s: number): string => new Date(Date.parse("2030-01-01T00:00:00.000Z") + s * 1000).toISOString();
const hook = (o: Partial<TurnReport> = {}): TurnReport => ({ phase: "running", at: T(0), runtime: "pi", session_id: "pi-1", ...o });
const ext = (o: Partial<TurnReport> = {}): TurnReport =>
  ({ phase: "idle", at: T(0), runtime: "pi", session_id: "external:sentinel", external: { label: "sentinel", ttlSeconds: 900 }, ...o });
const changed = (r: ReturnType<typeof applyTurnReport>): TurnState => {
  if (r.kind !== "changed" && r.kind !== "refreshed") throw new Error(`not written: ${r.kind}`);
  return r.state;
};

describe("busy marker admission", () => {
  const marker: BusyMarker = { until: T(1200), source_label: "sentinel", reason: "headless worker", set_at: T(0) };

  it("admits a live marker", () => {
    const admitted = admitBusyMarker(JSON.stringify(marker), new Date(T(900)));
    expect(admitted).toEqual(marker);
    expect(Object.isFrozen(admitted)).toBe(true);
  });

  it.each([
    ["absent", null],
    ["invalid JSON", "{bad"],
    ["null JSON", "null"],
    ["missing fields", "{}"],
    ["invalid expiry", JSON.stringify({ ...marker, until: "never" })],
    ["invalid set time", JSON.stringify({ ...marker, set_at: "never" })],
    ["invalid source", JSON.stringify({ ...marker, source_label: "Sentinel!" })],
    ["non-string reason", JSON.stringify({ ...marker, reason: 42 })],
    ["expired", JSON.stringify({ ...marker, until: T(899) })],
    ["expiring exactly now", JSON.stringify({ ...marker, until: T(900) })],
  ])("rejects %s", (_label, raw) => {
    expect(admitBusyMarker(raw, new Date(T(900)))).toBeNull();
  });
});

describe("external turn state model", () => {
  it("records an external report as source external with its label; since is the phase start", () => {
    const state = changed(applyTurnReport(null, "lead", ext({ at: T(0) }), T(900)));
    expect(state).toMatchObject({ phase: "idle", since: T(0), reported_at: T(900), source: "external", source_label: "sentinel" });
  });

  it("never replaces a hook record, however old", () => {
    const hooked = changed(applyTurnReport(null, "lead", hook({ at: T(0) })));
    expect(applyTurnReport(hooked, "lead", ext({ at: T(5000) }), T(9000))).toEqual({ kind: "refused", state: hooked });
  });

  it("is replaced by any later hook report, even one timed before the observer's last look", () => {
    const observed = changed(applyTurnReport(null, "lead", ext({ at: T(0) }), T(900)));
    const next = changed(applyTurnReport(observed, "lead", hook({ phase: "running", at: T(600) })));
    expect(next).toMatchObject({ phase: "running", since: T(600), source: "hook" });
    expect(next.source_label).toBeUndefined();
  });

  it("keeps its since when the same phase is reported again, and changes on a new phase", () => {
    const first = changed(applyTurnReport(null, "lead", ext({ at: T(0) }), T(900)));
    const again = applyTurnReport(first, "lead", ext({ at: T(600) }), T(1200));
    expect(again).toEqual({ kind: "refreshed", state: { ...first, reported_at: T(1200) } });
    expect(changed(applyTurnReport(first, "lead", ext({ phase: "running", at: T(1200) }), T(1200)))).toMatchObject({ phase: "running", since: T(1200) });
    expect(applyTurnReport(first, "lead", ext({ at: T(0) }), T(100))).toEqual({ kind: "stale" });
  });

  it.each([
    ["a bad label", ext({ external: { label: "Sentinel!", ttlSeconds: 900 } })],
    ["a TTL under a minute", ext({ external: { label: "sentinel", ttlSeconds: 30 } })],
    ["a TTL over a day", ext({ external: { label: "sentinel", ttlSeconds: 86_401 } })],
    ["a phase that starts after it was observed", ext({ at: T(1000) })],
  ])("refuses %s", (_label, r) => {
    expect(applyTurnReport(null, "lead", r, T(900))).toEqual({ kind: "invalid" });
  });

  it("reads records written before sources existed as hook records", () => {
    expect(admitTurnState({ agent: "a", phase: "idle", since: T(0), runtime: "claude", session_id: "s" })).toMatchObject({ source: "hook" });
    expect(admitTurnState({ agent: "a", phase: "idle", since: T(0), runtime: "claude", session_id: "s", source: "external" })).toBeNull();
  });

  it("lets the watchdog judge a hookless lead's open work, and names the observer", () => {
    const observed = changed(applyTurnReport(null, "lead", ext({ at: T(0) }), T(900)));
    const state = deriveDormancy("lead", "soa", {
      turn: observed, inbox: null, claim: { kind: "claim", id: "c1", at: T(60), subject: "1 task(s)" }, requests: [],
    }, new Date(Date.parse(T(2000))));
    expect(state).toMatchObject({ kind: "dormant", turn: "idle", since: T(60), observed_by: "sentinel" });
  });
});

describe("gptqueue-turn-state arguments", () => {
  const ok = ["--name", "lead", "--state", "idle", "--runtime", "pi", "--source", "sentinel", "--ttl", "900"];
  const observer = ["--name", "lead", "--source", "sentinel"];
  it("parses a full command", () => {
    expect(parseTurnStateArgs([...ok, "--since", "2030-01-01T00:00:00Z"], {})).toEqual({
      ok: true, command: { mode: "state", name: "lead", phase: "idle", runtime: "pi", label: "sentinel", ttlSeconds: 900, since: "2030-01-01T00:00:00.000Z", redisUrl: "redis://127.0.0.1:6379" },
    });
  });

  it("parses busy-until with an optional reason and normalizes its zone", () => {
    expect(parseTurnStateArgs([...observer, "--busy-until", "2030-01-01T01:00:00+01:00", "--reason", "worker is running"], { REDIS_URL })).toEqual({
      ok: true, command: { mode: "busy", name: "lead", label: "sentinel", until: T(0), reason: "worker is running", redisUrl: REDIS_URL },
    });
    expect(parseTurnStateArgs([...observer, "--busy-until", T(0)], {})).toMatchObject({ ok: true, command: { mode: "busy", reason: "" } });
  });

  it("parses clear-busy", () => {
    expect(parseTurnStateArgs([...observer, "--clear-busy", "--redis-url", REDIS_URL], {})).toEqual({
      ok: true, command: { mode: "clear", name: "lead", label: "sentinel", redisUrl: REDIS_URL },
    });
  });

  it.each([
    ["no name", ok.slice(2)],
    ["a bad state", ["--name", "l", "--state", "busy", "--runtime", "pi", "--source", "s", "--ttl", "900"]],
    ["a bad runtime", ["--name", "l", "--state", "idle", "--runtime", "opencode", "--source", "s", "--ttl", "900"]],
    ["a bad ttl", ["--name", "l", "--state", "idle", "--runtime", "pi", "--source", "s", "--ttl", "15m"]],
    ["a bad since", [...ok, "--since", "yesterday"]],
    ["an unknown flag", [...ok, "--force"]],
    ["no mode", observer],
    ["state and busy modes", [...ok, "--busy-until", T(0)]],
    ["state and clear modes", [...ok, "--clear-busy"]],
    ["busy and clear modes", [...observer, "--busy-until", T(0), "--clear-busy"]],
    ["all three modes", [...ok, "--busy-until", T(0), "--clear-busy"]],
    ["name with whitespace", ["--name", "lead a", ...ok.slice(2)]],
    ["reserved system name", ["--name", "gptqueue-system", ...ok.slice(2)]],
    ["reserved log name", ["--name", "escalation-log", ...ok.slice(2)]],
    ["scientific TTL", [...ok.slice(0, -1), "1e3"]],
    ["non-ISO since", [...ok, "--since", "3/5/2030"]],
    ["overlong reason", [...observer, "--busy-until", T(0), "--reason", "x".repeat(201)]],
    ["non-ISO busy-until", [...observer, "--busy-until", "3/5/2030"]],
    ["busy-until without a zone", [...observer, "--busy-until", "2030-01-01T00:00:00"]],
    ["state-only flag in busy mode", [...observer, "--busy-until", T(0), "--ttl", "900"]],
    ["busy-only flag in state mode", [...ok, "--reason", "worker"]],
    ["busy-only flag in clear mode", [...observer, "--clear-busy", "--reason", "worker"]],
  ])("rejects %s", (_label, argv) => {
    expect(parseTurnStateArgs(argv, {}).ok).toBe(false);
  });
});

describe("external turn state store (Redis)", () => {
  let redis: Redis;
  const names: string[] = [];
  beforeAll(() => { redis = new Redis(REDIS_URL); });
  afterAll(async () => {
    if (names.length > 0) await redis.del(...names.flatMap((n) => [SESSION_KEYS.turnState(n), SESSION_KEYS.turnBusy(n)]));
    redis.disconnect();
  });
  const name = () => { const n = `ts-ext-${randomUUID().slice(0, 8)}`; names.push(n); return n; };

  it("writes with the observer's TTL and refuses to touch a hook record", async () => {
    const store = new TurnStateStore(redis);
    const a = name();
    const now = new Date().toISOString();
    expect((await store.report(a, ext({ at: now, external: { label: "sentinel", ttlSeconds: 120 } }), now)).kind).toBe("changed");
    const ttl = await redis.ttl(SESSION_KEYS.turnState(a));
    expect(ttl).toBeGreaterThan(100);
    expect(ttl).toBeLessThanOrEqual(120);
    const b = name();
    await store.report(b, hook({ at: now }));
    expect((await store.report(b, ext({ at: now }), now)).kind).toBe("refused");
    expect((await store.read(b))?.source).toBe("hook");
  });

  it("expires a busy marker by its requested deadline, keeps turn state separate and clears only for its owner", async () => {
    const store = new TurnStateStore(redis);
    const lead = name();
    const now = new Date();
    const marker: BusyMarker = {
      until: new Date(now.getTime() + 120_000).toISOString(), source_label: "sentinel", reason: "worker", set_at: now.toISOString(),
    };
    await store.report(lead, hook({ at: now.toISOString() }));
    const turnBefore = await redis.get(SESSION_KEYS.turnState(lead));
    expect(await store.setBusy(lead, marker, now)).toBe("set");
    // Another observer cannot overwrite a live marker it does not own; the owner can refresh it.
    expect(await store.setBusy(lead, { ...marker, source_label: "other-observer", until: new Date(now.getTime() + 60_000).toISOString() }, now)).toBe("not_owner");
    expect(await store.setBusy(lead, marker, now)).toBe("set");
    const ttl = await redis.ttl(SESSION_KEYS.turnBusy(lead));
    expect(ttl).toBeGreaterThan(0);
    expect(ttl).toBeLessThanOrEqual(120);
    expect(await store.readBusy(lead, now)).toEqual(marker);
    const raw = await redis.get(SESSION_KEYS.turnBusy(lead));
    expect(await store.clearBusy(lead, "other-observer")).toBe("not_owner");
    expect(await redis.get(SESSION_KEYS.turnBusy(lead))).toBe(raw);
    expect(await store.clearBusy(lead, "sentinel")).toBe("cleared");
    expect(await redis.exists(SESSION_KEYS.turnBusy(lead))).toBe(0);
    expect(await store.readBusy(lead, now)).toBeNull();
    expect(await store.clearBusy(lead, "sentinel")).toBe("absent");
    expect(await redis.get(SESSION_KEYS.turnState(lead))).toBe(turnBefore);
    // An unreadable marker has no owner: anyone may replace or clear it.
    await redis.set(SESSION_KEYS.turnBusy(lead), "{not json", "EX", 60);
    expect(await store.clearBusy(lead, "other-observer")).toBe("cleared");
  });

  const BIN = join(import.meta.dirname, "..", "bin", "gptqueue-turn-state");
  const BUILT = existsSync(join(import.meta.dirname, "..", "dist", "core", "turn-state-cli.js"));
  it.skipIf(!BUILT)("the CLI writes, refuses over a hook record (exit 3) and rejects bad usage (exit 2)", async () => {
    const env = privateRedisEnv(process.env, REDIS_URL);
    const lead = name();
    const run = (args: string[]) => spawnSync(process.execPath, [BIN, ...args, "--redis-url", REDIS_URL], { encoding: "utf8", env });
    const first = run(["--name", lead, "--state", "idle", "--runtime", "pi", "--source", "sentinel", "--ttl", "900"]);
    expect(first.status).toBe(0);
    expect(JSON.parse(first.stdout)).toMatchObject({ result: "changed", state: { source: "external", source_label: "sentinel", phase: "idle" } });
    const hooked = name();
    await new TurnStateStore(redis).report(hooked, hook({ at: new Date().toISOString() }));
    const refused = run(["--name", hooked, "--state", "idle", "--runtime", "pi", "--source", "sentinel", "--ttl", "900"]);
    expect(refused.status).toBe(3);
    expect(JSON.parse(refused.stdout).result).toBe("refused");
    expect(run(["--name", lead, "--state", "nap"]).status).toBe(2);
  });

  it.skipIf(!BUILT)("the CLI sets busy (exit 0), refuses another source's clear (exit 3), then clears for the owner (exit 0)", async () => {
    const env = privateRedisEnv(process.env, REDIS_URL);
    const lead = name();
    const run = (args: string[]) => spawnSync(process.execPath, [BIN, "--name", lead, ...args, "--redis-url", REDIS_URL], { encoding: "utf8", env });
    const until = new Date(Date.now() + 120_000).toISOString();
    const first = run(["--busy-until", until, "--source", "sentinel", "--reason", "worker"]);
    expect(first.status, first.stderr).toBe(0);
    expect(JSON.parse(first.stdout)).toMatchObject({ result: "busy", marker: { until, source_label: "sentinel", reason: "worker" } });
    const raw = await redis.get(SESSION_KEYS.turnBusy(lead));
    const refused = run(["--clear-busy", "--source", "other-observer"]);
    expect(refused.status, refused.stderr).toBe(3);
    expect(JSON.parse(refused.stdout)).toEqual({ result: "not_owner" });
    expect(await redis.get(SESSION_KEYS.turnBusy(lead))).toBe(raw);
    const cleared = run(["--clear-busy", "--source", "sentinel"]);
    expect(cleared.status, cleared.stderr).toBe(0);
    expect(JSON.parse(cleared.stdout)).toEqual({ result: "cleared" });
    expect(await redis.exists(SESSION_KEYS.turnBusy(lead))).toBe(0);
  });
});
