/**
 * Session liveness rules, tested directly (no sockets, no timers).
 *
 * These are the regressions for the reviewed defect: an UNSUCCESSFUL standing-
 * stream attempt must not change recorded state. Before the fix, an attempt
 * marked the session ever-streamed and cleared any pending disconnect deadline
 * before the server had accepted it, so a refused GET could subject a POST-only
 * session to the disconnect grace, postpone an expiry that was already due, or
 * hog stream ownership so an accepted stream went untracked.
 */
import { describe, expect, it } from "vitest";
import {
  ATTEMPT_HOLD_CAP_MS,
  observeResponseCommit,
  SessionActivityTracker,
  type ResponseLike,
} from "../src/transports/session-activity.js";

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** A ResponseLike whose close/finish we can fire on demand. */
class FakeResponse implements ResponseLike {
  writableEnded = false;
  private readonly handlers = new Map<string, Array<() => void>>();
  on(event: "close" | "finish", cb: () => void): this {
    const list = this.handlers.get(event) ?? [];
    list.push(cb);
    this.handlers.set(event, list);
    return this;
  }
  emit(event: "close" | "finish"): void {
    if (event === "finish" || event === "close") this.writableEnded = true;
    for (const cb of this.handlers.get(event) ?? []) cb();
    // Node emits both for a completed response; emulate finish-then-close.
    if (event === "finish") for (const cb of this.handlers.get("close") ?? []) cb();
  }
  getHeader(): unknown {
    return undefined;
  }
}

const SSE = "text/event-stream";
const JSON_CT = "application/json";

describe("session activity: standing-stream acceptance", () => {
  it("a refused attempt changes nothing (not ever-streamed, deadline preserved)", () => {
    const t = new SessionActivityTracker();
    const now = 1_000;
    t.ensureSession("s1", now);
    // A POST-only session with a deadline already running from an earlier stream.
    const earlier = new FakeResponse();
    t.attemptStream("s1", earlier, now).acceptIfStreaming(SSE, false);
    earlier.emit("close");
    const afterClose = t.read("s1")!;
    expect(afterClose.stream).toBe(false);
    expect(afterClose.disconnectedAt).not.toBeNull();
    const deadline = afterClose.disconnectedAt;

    // A refused GET (406/409 body) arrives: already ended, JSON content type.
    const refused = new FakeResponse();
    refused.writableEnded = true;
    const attempt = t.attemptStream("s1", refused, now + 100);
    attempt.acceptIfStreaming(JSON_CT, true);
    const after = t.read("s1")!;
    expect(after.disconnectedAt, "the running deadline is not cleared").toBe(deadline);
    expect(after.stream).toBe(false);
    expect(after.streamOwner).toBeNull();
  });

  it("a refused attempt does not mark a POST-only session as ever-streamed", () => {
    const t = new SessionActivityTracker();
    t.ensureSession("p1", 0);
    const post = new FakeResponse();
    t.trackRequest("p1", post, 0);
    post.emit("finish");
    // A single refused standing-stream attempt on a POST-only session.
    const refused = new FakeResponse();
    refused.writableEnded = true;
    t.attemptStream("p1", refused, 10).acceptIfStreaming(JSON_CT, true);
    refused.emit("finish");

    const state = t.read("p1")!;
    expect(state.everStreamed, "still POST-only").toBe(false);
    expect(state.disconnectedAt, "so no disconnect grace applies").toBeNull();
    expect(t.disconnectedPast(10 + 60_000, 5_000), "never expired by the disconnect rule").toEqual([]);
  });

  it("an accepted stream is tracked, and losing it starts the grace", () => {
    const t = new SessionActivityTracker();
    t.ensureSession("s2", 0);
    const res = new FakeResponse();
    t.attemptStream("s2", res, 0).acceptIfStreaming(SSE, false);

    let state = t.read("s2")!;
    expect(state.stream).toBe(true);
    expect(state.everStreamed).toBe(true);
    expect(state.disconnectedAt).toBeNull();
    expect(t.disconnectedPast(100_000, 5_000), "a connected stream is never expired").toEqual([]);

    res.emit("close");
    state = t.read("s2")!;
    expect(state.stream).toBe(false);
    expect(state.disconnectedAt).not.toBeNull();
    const deadline = state.disconnectedAt!;
    expect(t.disconnectedPast(deadline + 4_000, 5_000), "not before the grace").toEqual([]);
    expect(t.disconnectedPast(deadline + 5_000, 5_000), "after the grace").toEqual(["s2"]);
  });

  it("an accepted stream is not masked by an earlier refused attempt", () => {
    const t = new SessionActivityTracker();
    t.ensureSession("s3", 0);
    // Refused first (no Accept header -> 406 body).
    const refused = new FakeResponse();
    refused.writableEnded = true;
    t.attemptStream("s3", refused, 0).acceptIfStreaming(JSON_CT, true);
    // Then the real stream.
    const accepted = new FakeResponse();
    t.attemptStream("s3", accepted, 10).acceptIfStreaming(SSE, false);

    expect(t.read("s3")!.stream, "the accepted stream owns liveness").toBe(true);
    expect(t.disconnectedPast(10 + 60_000, 5_000), "and it is not expired while open").toEqual([]);

    accepted.emit("close");
    expect(t.read("s3")!.stream).toBe(false);
  });

  it("an overlapping refused attempt cannot clear an accepted stream's ownership", () => {
    const t = new SessionActivityTracker();
    t.ensureSession("s4", 0);
    const accepted = new FakeResponse();
    t.attemptStream("s4", accepted, 0).acceptIfStreaming(SSE, false);

    // Overlapping GET: ended 409 body.
    const overlap = new FakeResponse();
    overlap.writableEnded = true;
    t.attemptStream("s4", overlap, 10).acceptIfStreaming(JSON_CT, true);
    overlap.emit("finish");

    expect(t.read("s4")!.stream, "the accepted stream still owns liveness").toBe(true);
    expect(t.disconnectedPast(10 + 60_000, 5_000)).toEqual([]);
  });

  it("a request in flight holds the session, and finishing it releases it", () => {
    // Deterministic across clock advancement: the tracker's later handlers read
    // an injected clock, so this test advances time explicitly and asserts the
    // real grace boundary instead of depending on elapsed wall time (the old
    // version mixed an injected `now` with the tracker's own Date.now()).
    let now = 1_000_000;
    const t = new SessionActivityTracker(() => now);
    t.ensureSession("s5", now);

    const res = new FakeResponse();
    t.attemptStream("s5", res, now).acceptIfStreaming(SSE, false);
    now += 10;
    res.emit("close"); // the accepted stream is lost: grace starts at `now`
    const deadline = t.read("s5")!.disconnectedAt!;
    expect(deadline, "the deadline is the clock value at close").toBe(now);

    // A long-poll arrives and is held while the clock advances far past grace.
    const held = new FakeResponse();
    t.trackRequest("s5", held, now);
    now += 10 * 60_000;
    expect(t.disconnectedPast(now, 5_000), "a held long-poll keeps the session").toEqual([]);

    // Released: the grace runs from the release, not from the original close.
    held.emit("finish");
    const releasedAt = now;
    expect(t.read("s5")!.disconnectedAt, "the release restarts the grace").toBe(releasedAt);
    expect(t.disconnectedPast(releasedAt + 4_999, 5_000), "not before the grace").toEqual([]);
    expect(t.disconnectedPast(releasedAt + 5_000, 5_000), "exactly at the grace").toEqual(["s5"]);
  });

  it("zero grace disables the disconnect sweep but not the idle timeout", () => {
    const t = new SessionActivityTracker();
    t.ensureSession("s6", 0);
    const res = new FakeResponse();
    t.attemptStream("s6", res, 0).acceptIfStreaming(SSE, false);
    res.emit("close");
    const closedAt = t.read("s6")!.disconnectedAt ?? t.read("s6")!.lastSeen;
    expect(t.disconnectedPast(closedAt + 600_000, 0), "0 = no automatic disconnect expiry").toEqual([]);
    expect(t.idlePast(closedAt + 60_000, 60_000), "idle expiry still applies").toEqual(["s6"]);
  });

  it("forget removes the session from both rules", () => {
    const t = new SessionActivityTracker();
    t.ensureSession("s7", 0);
    t.forget("s7");
    expect(t.has("s7")).toBe(false);
    expect(t.idlePast(Date.now() + 60_000, 1)).toEqual([]);
  });
});

/** A ResponseLike that also models Node's header-commit methods. */
class CommitResponse implements ResponseLike {
  writableEnded = false;
  contentType = "";
  private readonly handlers = new Map<string, Array<() => void>>();
  writeHead(_status: number): this { return this; }
  flushHeaders(): void { /* content type is set before this in the test */ }
  write(_chunk: string): void { /* body write implies commit */ }
  end(): this { this.writableEnded = true; this.emit("finish"); return this; }
  on(event: "close" | "finish", cb: () => void): this {
    const list = this.handlers.get(event) ?? [];
    list.push(cb);
    this.handlers.set(event, list);
    return this;
  }
  emit(event: "close" | "finish"): void {
    for (const cb of this.handlers.get(event) ?? []) cb();
  }
  getHeader(name: string): unknown { return name.toLowerCase() === "content-type" ? this.contentType : undefined; }
}

describe("session activity: acceptance is observed, not polled", () => {
  it("accepts a reconnect whose headers commit long after any sampling window, clearing the running deadline", async () => {
    const t = new SessionActivityTracker();
    const now = Date.now();
    t.ensureSession("r1", now);

    // Previous stream lost, so a disconnect deadline is already running.
    const lost = new CommitResponse();
    t.attemptStream("r1", lost, now).acceptIfStreaming(SSE, false);
    lost.emit("close");
    const deadline = t.read("r1")!.disconnectedAt!;
    expect(t.disconnectedPast(deadline + 5_000, 5_000), "the old deadline would expire it").toEqual(["r1"]);

    // The client reconnects; its headers are committed only after a delay longer
    // than any fixed sampling window.
    const reconnected = new CommitResponse();
    const attempt = t.attemptStream("r1", reconnected, now);
    observeResponseCommit(reconnected as unknown as Record<string, unknown>, () =>
      attempt.acceptIfStreaming(String(reconnected.getHeader("content-type") ?? ""), reconnected.writableEnded === true));

    reconnected.writeHead(200); // status line first: decision not yet possible
    await sleep(60);            // delayed acceptance
    // While pending, the deadline is PAUSED: disconnectedAt is null and the real
    // value is held aside, so a sweep cannot select the session.
    expect(t.read("r1")!.disconnectedAt, "paused while headers are pending").toBeNull();
    expect(t.read("r1")!.priorDeadline, "the prior deadline is held aside").toBe(deadline);
    expect(t.disconnectedPast(deadline + 5_000, 5_000), "and it is not expirable while pending").toEqual([]);

    reconnected.contentType = SSE;
    reconnected.flushHeaders(); // the commit point

    const after = t.read("r1")!;
    expect(after.stream, "the reconnected stream owns liveness").toBe(true);
    expect(after.disconnectedAt, "and the running deadline is cleared").toBeNull();
    expect(t.disconnectedPast(deadline + 600_000, 5_000), "a live reconnect is never expired").toEqual([]);

    // Losing it again starts a fresh grace.
    reconnected.emit("close");
    expect(t.read("r1")!.disconnectedAt).not.toBeNull();
  });

  it("stops observing once acceptance is decided, and never accepts a JSON refusal", () => {
    const t = new SessionActivityTracker();
    t.ensureSession("r2", 0);
    const refused = new CommitResponse();
    const attempt = t.attemptStream("r2", refused, 0);
    const observed = observeResponseCommit(refused as unknown as Record<string, unknown>, () =>
      attempt.acceptIfStreaming(String(refused.getHeader("content-type") ?? ""), refused.writableEnded === true));

    refused.contentType = "application/json";
    refused.writeHead(200);
    refused.write("{error}");
    refused.end(); // a refusal: observation ends here, nothing accepted
    expect(t.read("r2")!.stream).toBe(false);
    expect(t.read("r2")!.everStreamed).toBe(false);
    // The commit methods are restored once observation stops.
    expect((refused as unknown as { writeHead: unknown }).writeHead).toBe(CommitResponse.prototype.writeHead);
    observed.stop();
  });
});

describe("session activity: a sweep due while a reconnect is still pending", () => {
  it("does not expire a session whose deadline is due but whose reconnect has not committed yet", () => {
    const t = new SessionActivityTracker();
    const base = 1_000_000;
    t.ensureSession("p1", base);
    // A stream was accepted and then lost: a deadline is running.
    const lost = new FakeResponse();
    t.attemptStream("p1", lost, base).acceptIfStreaming(SSE, false);
    lost.emit("close");
    const deadline = t.read("p1")!.disconnectedAt!;
    expect(t.disconnectedPast(deadline + 5_000, 5_000)).toEqual(["p1"]);

    // The client reconnects; nothing has committed yet. A sweep lands at exactly
    // this instant, with the grace already exceeded.
    const reconnecting = new FakeResponse();
    const attempt = t.attemptStream("p1", reconnecting, deadline + 5_000);
    expect(t.disconnectedPast(deadline + 5_000, 5_000), "a pending attempt is never selected").toEqual([]);
    expect(t.disconnectedPast(deadline + 5_000 + ATTEMPT_HOLD_CAP_MS - 1, 5_000), "nor while the hold lasts").toEqual([]);

    // Headers commit: accepted, deadline gone for good.
    attempt.acceptIfStreaming(SSE, false);
    expect(t.read("p1")!.stream).toBe(true);
    expect(t.read("p1")!.disconnectedAt).toBeNull();
    expect(t.disconnectedPast(deadline + 600_000, 5_000), "a live reconnect is never expired").toEqual([]);

    // Losing it again starts a fresh grace.
    reconnecting.emit("close");
    expect(t.read("p1")!.disconnectedAt).not.toBeNull();
  });

  it("restores the exact prior deadline when the attempt is refused (neither cleared nor extended)", () => {
    const t = new SessionActivityTracker();
    const base = 2_000_000;
    t.ensureSession("p2", base);
    const lost = new FakeResponse();
    t.attemptStream("p2", lost, base).acceptIfStreaming(SSE, false);
    lost.emit("close");
    const deadline = t.read("p2")!.disconnectedAt!;

    // A refused GET (already ended, JSON body).
    const refused = new FakeResponse();
    refused.writableEnded = true;
    t.attemptStream("p2", refused, deadline + 4_000).acceptIfStreaming(JSON_CT, true);
    expect(t.read("p2")!.disconnectedAt, "the deadline is restored verbatim").toBe(deadline);

    // So the session expires on the ORIGINAL deadline, not later.
    expect(t.disconnectedPast(deadline + 4_999, 5_000)).toEqual([]);
    expect(t.disconnectedPast(deadline + 5_000, 5_000)).toEqual(["p2"]);
  });

  it("a refused attempt ending without classification also restores the deadline", () => {
    const t = new SessionActivityTracker();
    const base = 3_000_000;
    t.ensureSession("p3", base);
    const lost = new FakeResponse();
    t.attemptStream("p3", lost, base).acceptIfStreaming(SSE, false);
    lost.emit("close");
    const deadline = t.read("p3")!.disconnectedAt!;

    const refused = new FakeResponse();
    t.attemptStream("p3", refused, deadline + 1_000);
    refused.emit("finish"); // ends without ever being accepted
    expect(t.read("p3")!.disconnectedAt).toBe(deadline);
  });

  it("does not leak indefinitely: past the hold cap the paused deadline applies again", () => {
    const t = new SessionActivityTracker();
    const base = 4_000_000;
    t.ensureSession("p4", base);
    const lost = new FakeResponse();
    t.attemptStream("p4", lost, base).acceptIfStreaming(SSE, false);
    lost.emit("close");
    const deadline = t.read("p4")!.disconnectedAt!;

    // An attempt arrives and never commits and never ends (a hung request).
    const pendingSince = deadline + 1_000;
    t.attemptStream("p4", new FakeResponse(), pendingSince);
    expect(
      t.disconnectedPast(pendingSince + ATTEMPT_HOLD_CAP_MS - 1, 5_000),
      "held while the pause is legitimate",
    ).toEqual([]);
    expect(
      t.disconnectedPast(pendingSince + ATTEMPT_HOLD_CAP_MS + 5_000, 5_000),
      "past the cap the session is reclaimable again",
    ).toEqual(["p4"]);
  });

  it("a refused attempt beside an accepted one leaves the accepted stream owning liveness", () => {
    const t = new SessionActivityTracker();
    const base = 5_000_000;
    t.ensureSession("p5", base);
    const lost = new FakeResponse();
    t.attemptStream("p5", lost, base).acceptIfStreaming(SSE, false);
    lost.emit("close");

    const accepted = new FakeResponse();
    const refused = new FakeResponse();
    refused.writableEnded = true;
    const acceptedAttempt = t.attemptStream("p5", accepted, base + 10);
    const refusedAttempt = t.attemptStream("p5", refused, base + 11);
    acceptedAttempt.acceptIfStreaming(SSE, false);
    refusedAttempt.acceptIfStreaming(JSON_CT, true);

    const state = t.read("p5")!;
    expect(state.stream, "the accepted stream owns it").toBe(true);
    expect(state.disconnectedAt, "and no stale deadline was restored").toBeNull();
    expect(state.pendingAttempts).toBe(0);
    expect(t.disconnectedPast(base + 600_000, 5_000)).toEqual([]);
  });
});

describe("session activity: a refusal must not erase a newer grace (D1)", () => {
  it("keeps the deadline started by a closing accepted stream when a pending overlap then refuses", () => {
    const t = new SessionActivityTracker();
    const base = Date.now();
    t.ensureSession("d1", base);

    // A is the accepted standing stream and the session is live.
    const accepted = new FakeResponse();
    t.attemptStream("d1", accepted, base).acceptIfStreaming(SSE, false);
    expect(t.read("d1")!.disconnectedAt).toBeNull();

    // An overlapping attempt B arrives and has not committed. Because the
    // session was live, the deadline paused here is null.
    const overlap = new FakeResponse();
    const overlapAttempt = t.attemptStream("d1", overlap, base + 1);
    expect(t.read("d1")!.priorDeadline).toBeNull();

    // A closes while B is still pending: a real grace deadline T starts.
    accepted.emit("close");
    const T = t.read("d1")!.disconnectedAt;
    expect(T, "A's close started a real grace").not.toBeNull();

    // B is then refused. It must NOT restore the (null) paused deadline and
    // erase T, which would strand the session until the 1 h idle timeout.
    overlapAttempt.acceptIfStreaming(JSON_CT, true);
    expect(t.read("d1")!.disconnectedAt, "the newer grace survives the refusal").toBe(T);
    expect(
      t.disconnectedPast(T! + 5_000, 5_000),
      "so the session is still grace-expired, not stranded until idle",
    ).toEqual(["d1"]);
  });

  it("still restores a paused deadline when nothing else has set one", () => {
    // The guard must not weaken the property Identity required earlier: with no
    // newer deadline, a refusal restores the exact prior value.
    const t = new SessionActivityTracker();
    const base = 7_000_000;
    t.ensureSession("d2", base);
    const lost = new FakeResponse();
    t.attemptStream("d2", lost, base).acceptIfStreaming(SSE, false);
    lost.emit("close");
    const deadline = t.read("d2")!.disconnectedAt!;

    const refused = new FakeResponse();
    refused.writableEnded = true;
    t.attemptStream("d2", refused, deadline + 100).acceptIfStreaming(JSON_CT, true);
    expect(t.read("d2")!.disconnectedAt).toBe(deadline);
    expect(t.disconnectedPast(deadline + 5_000, 5_000)).toEqual(["d2"]);
  });

});

describe("session activity: overlapping pending attempts preserve the newest grace", () => {
  /**
   * The reviewer's scenario, driven on an INJECTED clock so the timing is exact:
   *   stream A accepted -> attempt B arrives (pause) -> A closes (real deadline T
   *   appears) -> attempt C arrives WHILE B is still pending -> B and C refused.
   * Before the fix, C's arrival cleared T while the pause had saved only null, so
   * the grace was lost and the session was stranded until the idle timeout.
   */
  const setup = () => {
    let now = 1_000_000;
    const tracker = new SessionActivityTracker(() => now);
    tracker.ensureSession("ov", now);

    const streamA = new FakeResponse();
    tracker.attemptStream("ov", streamA, now).acceptIfStreaming(SSE, false);
    expect(tracker.read("ov")!.stream).toBe(true);

    now += 10;
    const attemptB = tracker.attemptStream("ov", new FakeResponse(), now);
    now += 10;
    streamA.emit("close"); // a real grace deadline starts, at this clock value
    const T = tracker.read("ov")!.disconnectedAt;
    expect(T, "A's close started a real deadline").not.toBeNull();
    expect(T).toBe(now);
    return { tracker, attemptB, T: T!, advance: (ms: number) => { now += ms; } };
  };

  it("test 1: a second pending attempt preserves T and the pause; refusals restore T", () => {
    const { tracker, attemptB, T } = setup();
    const attemptC = tracker.attemptStream("ov", new FakeResponse(), T + 100);

    const paused = tracker.read("ov")!;
    expect(paused.disconnectedAt, "the pause is preserved while attempts are pending").toBeNull();
    expect(paused.priorDeadline, "and the NEWER deadline is what was saved").toBe(T);
    expect(paused.pendingAttempts).toBe(2);
    expect(tracker.disconnectedPast(T + 5_000, 5_000), "a pending attempt is never selected").toEqual([]);

    attemptB.acceptIfStreaming(JSON_CT, true); // refused
    attemptC.acceptIfStreaming(JSON_CT, true); // refused -> last classification restores
    expect(tracker.read("ov")!.disconnectedAt, "the ORIGINAL deadline T is restored, not null").toBe(T);
    expect(tracker.disconnectedPast(T + 4_999, 5_000), "not before the grace").toEqual([]);
    expect(tracker.disconnectedPast(T + 5_000, 5_000), "expires on T: the grace was not lost").toEqual(["ov"]);
  });

  it("test 2: ACCEPT exit — an accepted second attempt ends the pause and owns liveness", () => {
    const { tracker, attemptB, T } = setup();
    const accepted = new FakeResponse();
    const attemptC = tracker.attemptStream("ov", accepted, T + 100);
    attemptC.acceptIfStreaming(SSE, false);

    expect(tracker.read("ov")!.stream, "the accepted stream owns liveness").toBe(true);
    expect(tracker.read("ov")!.disconnectedAt, "no deadline while it is live").toBeNull();
    expect(tracker.disconnectedPast(T + 600_000, 5_000), "a live stream is never expired").toEqual([]);

    // The other pending attempt then refusing settles the pause without stranding it.
    attemptB.acceptIfStreaming(JSON_CT, true);
    const settled = tracker.read("ov")!;
    expect(settled.stream, "still live").toBe(true);
    expect(settled.disconnectedAt, "still no deadline").toBeNull();
    expect(settled.priorDeadline, "the pause is fully cleared once every attempt is classified").toBeNull();
    expect(settled.pendingAttempts).toBe(0);
  });

  it("test 3: MIXED exit — the first attempt accepts, the second refuses, liveness survives", () => {
    const { tracker, attemptB, T } = setup();
    const accepted = new FakeResponse();
    const attemptC = tracker.attemptStream("ov", accepted, T + 100);
    attemptB.acceptIfStreaming(SSE, false); // B accepted
    attemptC.acceptIfStreaming(JSON_CT, true); // C refused
    const state = tracker.read("ov")!;
    expect(state.stream).toBe(true);
    expect(state.disconnectedAt).toBeNull();
    expect(state.pendingAttempts).toBe(0);
  });

  it("test 4: at depth 3 a later attempt still adopts the newest deadline", () => {
    const { tracker, attemptB, T, advance } = setup();
    const attemptC = tracker.attemptStream("ov", new FakeResponse(), T + 100);
    expect(tracker.read("ov")!.priorDeadline, "the pause still holds T").toBe(T);

    // A genuinely ACCEPTED stream arrives and is then lost: a newer deadline T2.
    const liveE = new FakeResponse();
    const attemptE = tracker.attemptStream("ov", liveE, T + 200);
    attemptE.acceptIfStreaming(SSE, false);
    advance(100);
    liveE.emit("close");
    const T2 = tracker.read("ov")!.disconnectedAt;
    expect(T2, "the accepted stream's close started a second deadline").not.toBeNull();
    expect(T2).not.toBe(T);

    // A third attempt now arrives while B and C are still pending: it must adopt T2.
    const attemptF = tracker.attemptStream("ov", new FakeResponse(), T2! + 100);
    expect(tracker.read("ov")!.priorDeadline, "the NEWEST deadline is adopted").toBe(T2);
    expect(tracker.read("ov")!.disconnectedAt, "and the pause is preserved").toBeNull();

    for (const attempt of [attemptB, attemptC, attemptF]) attempt.acceptIfStreaming(JSON_CT, true);
    expect(tracker.read("ov")!.disconnectedAt, "the newest deadline survives all refusals").toBe(T2);
  });
});
