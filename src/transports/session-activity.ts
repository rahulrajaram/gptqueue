/**
 * Per-session request/stream activity, and the expiry decisions the daemon's
 * sweeps make from it.
 *
 * Extracted from the HTTP transport so the lifecycle rules can be tested
 * directly, without sockets or timers: every rule below is a decision about
 * state, and racing real HTTP responses to observe it would be flaky.
 *
 * Two liveness inputs:
 *  - REQUESTS: a POST in flight keeps the session busy (a held long-poll counts).
 *  - STANDING STREAM: a thin client keeps one SSE GET open for its lifetime.
 *    Only a response the server ACCEPTED as a streaming SSE response counts.
 *    An attempt the server refuses (406 without an Accept header, 409 for an
 *    overlapping stream) arrives already ended with a JSON body, and must leave
 *    the recorded state exactly as it found it: it is not evidence of a live
 *    stream, and it must not clear a disconnect deadline that is already
 *    running.
 */

export interface SessionActivity {
  lastSeen: number;
  /** Requests currently in flight. */
  open: number;
  /** An accepted standing stream is open: the client is connected. */
  stream: boolean;
  /** A standing stream was accepted at least once (thin client, not POST-only). */
  everStreamed: boolean;
  /** Identity of the response currently accepted as the standing stream. */
  streamOwner: object | null;
  /** When an accepted stream last closed with nothing in flight; null if connected. */
  disconnectedAt: number | null;
  /** Standing-stream attempts started but not yet classified (accepted or refused). */
  pendingAttempts: number;
  /** Start of the oldest unclassified attempt, for the hold cap. */
  pendingSince: number | null;
  /** Deadline PAUSED by the first outstanding attempt; restored if none is accepted. */
  priorDeadline: number | null;
}

/**
 * How long an unclassified attempt may pause a deadline.
 *
 * A reconnect must be protected from the instant it arrives, because between the
 * request arriving and its headers committing the session looks exactly like a
 * dead one. But an attempt that never commits and never ends must not hold a
 * session forever, so the pause is capped; past this the prior deadline applies
 * again and the session expires normally.
 */
export const ATTEMPT_HOLD_CAP_MS = 30_000;

/** The parts of an HTTP response this module needs. */
export interface ResponseLike {
  on(event: "close" | "finish", cb: () => void): unknown;
  writableEnded?: boolean;
  getHeader?(name: string): unknown;
}

const newActivity = (): SessionActivity => ({
  lastSeen: 0,
  open: 0,
  stream: false,
  everStreamed: false,
  streamOwner: null,
  disconnectedAt: null,
  pendingAttempts: 0,
  pendingSince: null,
  priorDeadline: null,
});

/** A handle for one standing-stream attempt. */
export interface StreamAttempt {
  /**
   * Claim liveness if this response really is an accepted standing stream:
   * `contentType` must be `text/event-stream` and the response must still be
   * open (`ended === false`).
   *
   * Returns true when the caller can STOP observing: the attempt owns liveness,
   * another accepted stream already does, or the response has ended (a refusal).
   * Returns false when headers are committed but the decision is not yet
   * decidable (for example the status line was written before the content type
   * was set), so observation continues to the next commit point. Safe to repeat.
   */
  acceptIfStreaming(contentType: string, ended: boolean): boolean;
  /** True once this attempt claimed liveness (diagnostics/tests). */
  readonly accepted: boolean;
}

export class SessionActivityTracker {
  private readonly activity = new Map<string, SessionActivity>();

  /**
   * Time source for the handlers that fire later (a response closing or
   * finishing). Production uses the wall clock; a test can inject a clock and
   * advance it explicitly, so grace boundaries are asserted exactly instead of
   * depending on how much real time happens to pass.
   */
  constructor(private readonly clock: () => number = Date.now) {}

  /** Record a newly initialized session. */
  ensureSession(sessionId: string, now: number): void {
    if (!this.activity.has(sessionId)) this.activity.set(sessionId, { ...newActivity(), lastSeen: now });
  }

  /** Forget a session entirely (on close/expiry). */
  forget(sessionId: string): void {
    this.activity.delete(sessionId);
  }

  has(sessionId: string): boolean {
    return this.activity.has(sessionId);
  }

  /** Read-only snapshot, for tests and diagnostics. */
  read(sessionId: string): SessionActivity | undefined {
    const entry = this.activity.get(sessionId);
    return entry === undefined ? undefined : { ...entry };
  }

  /** Every tracked session id. */
  ids(): string[] {
    return [...this.activity.keys()];
  }

  /** Mark one request in flight until its response closes or finishes. */
  trackRequest(sessionId: string, res: ResponseLike, now: number): void {
    const entry = this.activity.get(sessionId) ?? { ...newActivity(), lastSeen: now };
    entry.open += 1;
    entry.lastSeen = now;
    this.activity.set(sessionId, entry);
    let settled = false;
    const done = () => {
      if (settled) return;
      settled = true;
      entry.open -= 1;
      entry.lastSeen = this.clock();
      // A session with a live stream is connected; one that has never streamed
      // is POST-only and keeps the idle-timeout behaviour.
      if (entry.open === 0 && !entry.stream && entry.everStreamed) entry.disconnectedAt = this.clock();
    };
    res.on("close", done);
    res.on("finish", done);
  }

  /**
   * Track a standing-stream attempt. Nothing is recorded until the caller
   * accepts it, and only the owning response may release the flag.
   */
  attemptStream(sessionId: string, res: ResponseLike, now: number): StreamAttempt {
    const entry = this.activity.get(sessionId) ?? { ...newActivity(), lastSeen: now };
    this.activity.set(sessionId, entry);
    const token = {};
    let settled = false; // this response has ended
    let classified = false; // this attempt has been accepted or refused
    let accepted = false;

    // PAUSE the running deadline synchronously, the instant the attempt arrives.
    // Until the response commits we cannot tell a reconnect from a dead session,
    // so leaving the deadline live would let a sweep expire a session that has
    // just reconnected. The exact prior value is kept and restored verbatim if
    // this attempt is refused, so a refused GET neither clears nor extends it.
    if (entry.pendingAttempts === 0) {
      entry.priorDeadline = entry.disconnectedAt;
      entry.pendingSince = now;
    } else if (entry.disconnectedAt !== null) {
      // A NEWER deadline appeared while we were already paused (an accepted
      // stream closed while an earlier attempt was pending). Adopt it, so a
      // refusal restores the newest deadline instead of the stale one the pause
      // saved earlier. Without this, a second arriving attempt would record null
      // and the session's grace would be lost entirely.
      entry.priorDeadline = entry.disconnectedAt;
    }
    entry.pendingAttempts += 1;
    entry.disconnectedAt = null;

    const classify = (wasAccepted: boolean) => {
      if (classified) return;
      classified = true;
      accepted = wasAccepted;
      entry.pendingAttempts = Math.max(0, entry.pendingAttempts - 1);
      if (entry.pendingAttempts > 0) return; // other attempts still unclassified
      entry.pendingSince = null;
      if (wasAccepted || entry.streamOwner !== null) {
        // A live stream owns liveness: the paused deadline is gone for good.
        // (`streamOwner` matters when the LAST attempt to classify is a refusal
        // that arrived beside an accepted one: restoring then would resurrect a
        // stale deadline for a session that is streaming.)
        entry.priorDeadline = null;
        entry.disconnectedAt = null;
      } else {
        // Refused: restore the deadline exactly as it was, never extended --
        // but only if nothing has set a NEWER deadline since the pause began.
        // An accepted stream that closes while this attempt is still pending
        // starts a real grace period; a later refusal must not erase it, or the
        // session would fall through to the (1 h) idle timeout with its agent
        // still heartbeating as online.
        if (entry.disconnectedAt === null) entry.disconnectedAt = entry.priorDeadline;
        entry.priorDeadline = null;
      }
    };

    const release = (wasStreaming: boolean) => {
      if (settled) return;
      settled = true;
      entry.lastSeen = this.clock();
      if (entry.streamOwner !== token) {
        classify(false); // never accepted: a refused/aborted attempt
        return;
      }
      entry.streamOwner = null;
      entry.stream = false;
      classify(true); // it had been accepted, so the deadline must not be restored
      // Losing an accepted stream starts the grace.
      if (wasStreaming && entry.open === 0) entry.disconnectedAt = this.clock();
    };
    res.on("close", () => release(true));
    res.on("finish", () => release(entry.streamOwner === token));

    return {
      acceptIfStreaming: (contentType, ended) => {
        if (settled) return true; // already over
        if (ended) {
          classify(false); // refused/finished: restore the paused deadline
          return true;
        }
        if (!/text\/event-stream/i.test(contentType)) return false; // maybe next commit
        if (entry.streamOwner !== null) {
          classify(false); // another accepted stream owns liveness
          return true;
        }
        entry.streamOwner = token;
        entry.stream = true;
        entry.everStreamed = true;
        classify(true);
        entry.lastSeen = now;
        return true;
      },
      get accepted() { return accepted; },
    };
  }

  /**
   * Sessions to expire because an accepted stream closed and nothing reconnected
   * within `graceMs`. A never-streamed (POST-only) session is never selected.
   */
  disconnectedPast(now: number, graceMs: number): string[] {
    if (graceMs <= 0) return []; // 0 disables the disconnect sweep
    const expired: string[] = [];
    for (const [sid, entry] of this.activity) {
      if (entry.stream || entry.open > 0) continue;
      if (!entry.everStreamed) continue;
      // An unclassified attempt hides the deadline; activity is paused for it.
      const paused = entry.pendingAttempts > 0
        && entry.pendingSince !== null
        && now - entry.pendingSince <= ATTEMPT_HOLD_CAP_MS;
      const deadline = paused ? null : (entry.disconnectedAt ?? entry.priorDeadline);
      if (deadline === null) continue;
      if (now - deadline >= graceMs) expired.push(sid);
    }
    return expired;
  }

  /** Sessions to expire because they have been quiet past `idleMs`. */
  idlePast(now: number, idleMs: number): string[] {
    if (idleMs <= 0) return [];
    const expired: string[] = [];
    for (const [sid, entry] of this.activity) {
      if (entry.stream) continue; // connected: liveness is the stream's
      if (entry.open > 0) continue;
      if (now - entry.lastSeen >= idleMs) expired.push(sid);
    }
    return expired;
  }
}

/**
 * Call `onCommit` at each point where Node commits response headers, until it
 * returns true.
 *
 * This replaces polling: a stream's acceptance becomes observable exactly when
 * its headers are committed, whenever that happens. Node commits headers via
 * `writeHead` (explicitly or implicitly from the first `write`) or
 * `flushHeaders`, so the SDK cannot stream without passing one of them. Each
 * wrapper restores itself as soon as observation stops, so a streaming response
 * pays at most one extra call per commit point.
 */
export function observeResponseCommit(
  res: Record<string, unknown>,
  onCommit: () => boolean,
): { stop: () => void } {
  let stopped = false;
  const restorers: Array<() => void> = [];
  const restoreAll = () => {
    for (const restore of restorers.splice(0)) restore();
  };
  const fire = () => {
    if (stopped) return;
    let done = false;
    try {
      done = onCommit();
    } catch {
      done = false;
    }
    if (done) {
      stopped = true;
      restoreAll();
    }
  };
  for (const name of ["writeHead", "flushHeaders", "write", "end"]) {
    const original = res[name];
    if (typeof original !== "function") continue;
    const wrapped = function (this: unknown, ...args: unknown[]) {
      const result = (original as (...a: unknown[]) => unknown).apply(this, args);
      fire();
      return result;
    };
    res[name] = wrapped;
    restorers.push(() => {
      if (res[name] === wrapped) res[name] = original;
    });
  }
  return { stop: () => { stopped = true; restoreAll(); } };
}
