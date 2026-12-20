-------------------------- MODULE ConcurrentResumes -------------------------
EXTENDS Naturals, Sequences

CONSTANT Revision
ASSUME Revision \in {"c606011", "bdaec76"}

Fixed == Revision = "bdaec76"
Callers == {1, 2}
Ids == {"a", "b"}
Other(c) == 3 - c

\* One initially unbound client, two reconnectSession calls, one stable name
\* per ID, existing sessions and intact memberships. Retirement is a monotone
\* validation input. There are no competing client operations, close, expiry,
\* missing membership, or continuity writes. The proof step is an await only.
\* Each reply abstracts delivery to an awaiting continuation, including delays
\* such as the proof gates in daemon-session-ownership.test.ts. Ready starts
\* and finally cleanups drain FIFO before another reply. A separate invocation
\* may also come from already queued user code between microtasks.
\* "done" includes finally and collapses subsequent promise propagation.
VARIABLES id, job, micro, sameTurn, pending, held, generation, retired, recover
vars == <<id, job, micro, sameTurn, pending, held, generation, retired, recover>>

Init ==
    /\ id \in [Callers -> Ids]
    /\ job = [c \in Callers |-> [phase |-> "idle", leader |-> 0,
                               epoch |-> 0, staged |-> FALSE, attempt |-> 0,
                               unsafe |-> FALSE, displaced |-> FALSE,
                               reads |-> 0, result |-> "none"]]
    /\ micro = <<>>
    /\ sameTurn = FALSE
    /\ pending = 0
    /\ held = "none"
    /\ generation = 0
    /\ retired = {}
    /\ recover = 0

PendingFor(c) ==
    IF pending = 0 THEN FALSE ELSE pending # c /\ id[pending] = id[c]

Invoke(c) ==
    /\ job[c].phase = "idle"
    /\ LET d == Other(c)
           leader == IF PendingFor(c) THEN pending
                     ELSE IF Fixed /\ job[d].phase = "queued" /\ id[d] = id[c]
                          THEN d ELSE 0
       IN /\ job' = [job EXCEPT ![c].leader = leader,
                                  ![c].phase = IF leader = 0 THEN "queued" ELSE "join"]
          /\ micro' = IF leader = 0 THEN Append(micro, c) ELSE micro
    /\ UNCHANGED <<id, sameTurn, pending, held, generation, retired, recover>>

InvokeTogether(first) ==
    /\ \A c \in Callers : job[c].phase = "idle"
    /\ LET second == Other(first)
           share == Fixed /\ id[first] = id[second]
       IN /\ job' = [job EXCEPT ![first].phase = "queued",
                        ![second].phase = IF share THEN "join" ELSE "queued",
                        ![second].leader = IF share THEN first ELSE 0]
          /\ micro' = IF share THEN <<first>> ELSE <<first, second>>
    /\ sameTurn' = TRUE
    /\ UNCHANGED <<id, pending, held, generation, retired, recover>>

ReadSession(j) == [j EXCEPT !.phase = "session", !.reads = @ + 1]
Join(j) == [j EXCEPT !.phase = "join", !.leader = pending]
Finish(j, result) == [j EXCEPT !.phase = "cleanup", !.result = result]

Begin(c, j) ==
    LET attempt == [j EXCEPT !.epoch = generation, !.staged = (pending = c)]
    IN IF PendingFor(c) THEN Join(attempt)
       ELSE IF attempt.attempt = 1 /\ held = id[c]
            THEN [attempt EXCEPT !.phase = "cached"]
            ELSE ReadSession(attempt)

IsCurrent(c) ==
    /\ job[c].epoch = generation
    /\ ~job[c].staged \/ pending = c \/ (Fixed /\ pending = 0)

ResumeAfterReply(c) ==
    LET j == job[c]
    IN IF ~IsCurrent(c) THEN
           IF held = id[c] /\ j.attempt = 0
           THEN Begin(c, [j EXCEPT !.attempt = 1])
           ELSE Finish(j, "changed")
       ELSE IF j.phase = "session" THEN [j EXCEPT !.phase = "retirement"]
       ELSE IF j.phase = "proof" THEN [j EXCEPT !.phase = "heartbeat"]
       ELSE IF j.phase \in {"cached", "retirement"} /\ PendingFor(c) THEN Join(j)
       ELSE IF id[c] \in retired THEN Finish(j, "retired")
       ELSE IF j.phase = "retirement" THEN [j EXCEPT !.phase = "proof", !.staged = TRUE]
       ELSE Finish(j, "ok")

Reply(c) ==
    /\ micro = <<>>
    /\ job[c].phase \in {"session", "retirement", "proof", "heartbeat", "cached"}
    /\ LET next == ResumeAfterReply(c)
           publishes == job[c].phase = "heartbeat" /\ next.result = "ok"
           displaced == c = 1 /\ pending = 2 /\ job[2].phase = "proof"
                        /\ job[c].staged /\ next.result = "changed"
                        /\ generation = 0 /\ id[1] # id[2] /\ retired = {}
           unsafe == publishes /\ (pending \notin {0, c} \/ job[c].epoch # generation)
       IN /\ job' = [job EXCEPT ![c] = [next EXCEPT !.unsafe = unsafe,
                                                   !.displaced = displaced]]
          /\ micro' = IF next.phase = "cleanup" THEN <<c>> ELSE <<>>
          /\ pending' = IF publishes THEN 0 ELSE IF job[c].phase = "retirement" /\ IsCurrent(c)
                           /\ next.phase = "proof" THEN c ELSE pending
          /\ held' = IF publishes THEN id[c] ELSE held
          /\ generation' = IF publishes THEN generation + 1 ELSE generation
    /\ UNCHANGED <<id, sameTurn, retired, recover>>

Drain ==
    /\ micro # <<>>
    /\ LET c == Head(micro)
           d == Other(c)
           j == job[c]
       IN /\ micro' = Tail(micro)
          /\ IF j.phase = "queued"
                THEN /\ job' = [job EXCEPT ![c] = Begin(c, j)]
                     /\ UNCHANGED <<pending, recover>>
                ELSE /\ j.phase = "cleanup"
                     /\ job' = [job EXCEPT ![c].phase = "done"]
                     /\ pending' = IF pending = c THEN 0 ELSE pending
                     /\ recover' = IF pending = c /\ j.result = "retired"
                                      /\ id[c] # id[d] /\ job[d].staged
                                      /\ job[d].phase \in {"proof", "heartbeat"}
                                      /\ job[d].epoch = generation
                                    THEN d ELSE recover
    /\ UNCHANGED <<id, sameTurn, held, generation, retired>>

Retire(s) ==
    /\ micro = <<>>
    /\ s \notin retired
    /\ retired' = retired \cup {s}
    /\ UNCHANGED <<id, job, micro, sameTurn, pending, held, generation, recover>>

Next ==
    \/ \E c \in Callers : Invoke(c) \/ InvokeTogether(c) \/ Reply(c)
    \/ Drain
    \/ \E s \in Ids : Retire(s)

Spec == Init /\ [][Next]_vars

Settled(c) ==
    IF job[c].phase = "join" THEN job[job[c].leader].phase = "done"
    ELSE job[c].phase = "done"

\* Expected to fail at c606011 and hold at bdaec76.
SimultaneousShare ==
    sameTurn /\ id[1] = id[2] => job[1].reads + job[2].reads <= 1 /\ generation <= 1

\* Expected to fail at c606011 and hold at bdaec76. Applies only when the
\* later candidate clears its slot before the viable earlier
\* candidate checks again. No promise of fallback while the slot is occupied.
RecoveryAfterLaterRefusal ==
    IF recover = 0 THEN TRUE
    ELSE (Settled(recover) /\ id[recover] \notin retired) =>
         (job[recover].result = "ok" /\ held = id[recover])

\* Check the slot and generation before the borrow transition clears pending.
NoSupersededPublication == \A c \in Callers : ~job[c].unsafe

\* The displacement marker survives cleanup so the same trace must also
\* include the replacement's successful publication after the refusal.
DiagnosticNoSupersession ==
    ~(Settled(1) /\ Settled(2) /\ job[1].displaced /\ job[2].result = "ok"
      /\ held = id[2] /\ generation = 1 /\ retired = {})

DiagnosticNoSharedSuccess ==
    ~(sameTurn /\ id[1] = id[2] /\ Settled(1) /\ Settled(2)
      /\ generation = 1 /\ job[2].leader = 1)

\* Witness recovery with both callers settled.
DiagnosticNeverSettled == ~(Settled(1) /\ Settled(2) /\ recover # 0 /\ generation = 1)

=============================================================================
