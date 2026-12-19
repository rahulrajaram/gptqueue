-------------------------- MODULE SessionLifecycle --------------------------
EXTENDS Sequences

CONSTANT Revision
ASSUME Revision \in {"41b1fcf", "dd3aec5", "c606011"}

Legacy == Revision = "41b1fcf"
Current == Revision = "c606011"
Clients == {"owner", "peer"}
Peer == "peer"
Source == "source"
Target == "target"
Names == {Source, Target}
None == "none"

VARIABLES db, clients, resume, move, release, staleReconnect
vars == <<db, clients, resume, move, release, staleReconnect>>

\* One registered source session, one offline target with an exact mapping, and
\* background refresh enabled. Other occupancy and continuity guards pass.
\* A successful move consumes the source registry entry, so there is no move
\* back. The peer makes one full reconnect, with at most one retry.
\* The source has no provisional marker or runtime binding that would
\* prevent exact retirement. The adoption script does not require either.
Client(name, owned) ==
  [name |-> name, owned |-> owned, retained |-> None,
   timer |-> name, fifo |-> <<>>, closing |-> FALSE]

ResumeDone == [phase |-> "done", name |-> None, stale |-> FALSE,
               retry |-> FALSE]
MoveDone == [phase |-> "done", actor |-> None, candidate |-> FALSE]
ReleaseDone == [phase |-> "done", name |-> None, actor |-> None]

Init ==
  /\ db = [name |-> Source, member |-> Source, lease |-> TRUE,
           beats |-> {Source}, retired |-> FALSE, movedBy |-> None]
  /\ clients = [i \in Clients |-> IF i = Peer THEN Client(None, None)
                                  ELSE Client(Source, Source)]
  /\ resume = [phase |-> "idle", name |-> None, stale |-> FALSE,
               retry |-> FALSE]
  /\ move = [MoveDone EXCEPT !.phase = "idle"]
  /\ release = [ReleaseDone EXCEPT !.phase = "idle"]
  /\ staleReconnect = FALSE

Retired(name) == db.retired /\ name = Source
Valid(name) == name \in Names /\ db.name = name /\ db.member = name
MayBeat(name) ==
  /\ (Legacy \/ ~Retired(name))
  /\ (~Current \/ Valid(name))

\* Only the source is eligible for exact retirement in this slice.
\* The registry entry must still exist, and the name must be offline.
Retire ==
  /\ ~db.retired /\ Valid(Source)
  /\ ~db.lease /\ Source \notin db.beats
  /\ db' = [db EXCEPT !.retired = TRUE]
  /\ UNCHANGED <<clients, resume, move, release, staleReconnect>>

Expire ==
  /\ \/ /\ db.lease
        /\ db' = [db EXCEPT !.lease = FALSE]
     \/ \E n \in db.beats: db' = [db EXCEPT !.beats = @ \ {n}]
  /\ UNCHANGED <<clients, resume, move, release, staleReconnect>>

\* Each transport sends commands on one Redis connection. A command can
\* execute only at the head of that transport's FIFO. Replies can lag
\* execution, and commands on the other connection can execute meanwhile.
Cmd(kind, name) == [kind |-> kind, name |-> name]
Send(c, kind, name) == [c EXCEPT !.fifo = Append(@, Cmd(kind, name))]
AtHead(i, kind) ==
  /\ clients[i].fifo # <<>>
  /\ Head(clients[i].fifo).kind = kind

StartTimer(c, name, beatKind) ==
  LET started == [c EXCEPT !.timer = name] IN
  IF beatKind = None \/ c.closing THEN started
  ELSE Send(started, beatKind, name)

PeriodicBeat(i) ==
  /\ clients[i].timer # None
  /\ ~clients[i].closing
  /\ (~Current \/ clients[i].timer = clients[i].name)
  /\ \A j \in DOMAIN clients[i].fifo: clients[i].fifo[j].kind # "periodic"
  /\ clients' = [clients EXCEPT ![i] = Send(@, "periodic", @.timer)]
  /\ UNCHANGED <<db, resume, move, release, staleReconnect>>

\* Only a source read can predate the one move. Keep the actor even after
\* teardown so deleting the target cannot erase that ordering.
MovedByOther(name) == name = Source /\ db.movedBy = "owner"

CommitBeat(i) ==
  /\ \E kind \in {"periodic", "adoptionBeat", "resumeBeat"}: AtHead(i, kind)
  /\ LET beat == Head(clients[i].fifo) IN
     /\ db' = IF MayBeat(beat.name)
              THEN [db EXCEPT !.beats = @ \cup {beat.name}] ELSE db
     /\ staleReconnect' = (staleReconnect \/
           (beat.kind = "resumeBeat" /\ MayBeat(beat.name)
            /\ MovedByOther(beat.name)))
  /\ clients' = [clients EXCEPT ![i].fifo = Tail(@)]
  /\ UNCHANGED <<resume, move, release>>

\* One lease refresh at a time. Its Redis read and write are collapsed:
\* a changed address in the guarded revisions just makes the tick a no-op.
\* Refresh is session-keyed and restores membership at the durable name.
RefreshLease ==
  /\ db.name # None
  /\ (Legacy \/ ~Retired(db.name))
  /\ \E i \in Clients:
       /\ clients[i].timer # None /\ ~clients[i].closing
       /\ clients[i].fifo = <<>>
  /\ db' = [db EXCEPT !.lease = TRUE, !.member = db.name]
  /\ UNCHANGED <<clients, resume, move, release, staleReconnect>>

ReadSession ==
  /\ resume.phase = "idle" /\ clients[Peer].fifo = <<>>
  /\ ~clients[Peer].closing
  /\ db.name # None
  /\ resume' = [resume EXCEPT !.name = db.name, !.stale = FALSE,
                !.phase = IF Legacy THEN "bind" ELSE "retirement"]
  /\ UNCHANGED <<db, clients, move, release, staleReconnect>>

ReadRetirement ==
  /\ resume.phase = "retirement" /\ clients[Peer].fifo = <<>>
  /\ (Current => ~clients[Peer].closing)
  /\ ~resume.stale
  /\ resume' = IF Retired(resume.name) THEN ResumeDone
                ELSE [resume EXCEPT !.phase = IF Current THEN "validate"
                                                        ELSE "bind"]
  /\ UNCHANGED <<db, clients, move, release, staleReconnect>>

ResumeChanged ==
  /\ resume.phase \in {"retirement", "bind", "validate", "reply", "replyBad", "replyRetired", "finish"}
  /\ \/ (~Legacy /\ resume.stale)
     \/ (Current /\ clients[Peer].closing)
  /\ resume' = IF ~resume.retry /\ clients[Peer].name # None
                 /\ ~clients[Peer].closing
               THEN [resume EXCEPT !.phase = "idle", !.name = None,
                                   !.stale = FALSE, !.retry = TRUE]
               ELSE ResumeDone
  /\ UNCHANGED <<db, clients, move, release, staleReconnect>>

\* c606011 validates and renews in Redis before publishing the binding.
\* Record stale use here if Redis accepts the old address. The reply is a snapshot: the other transport can move the session
\* after validation, before the local generation check and publication.
ValidateResume ==
  /\ resume.phase = "validate" /\ ~resume.stale
  /\ ~clients[Peer].closing /\ clients[Peer].fifo = <<>>
  /\ IF Valid(resume.name)
        THEN IF Retired(resume.name)
               THEN /\ db' = db
                    /\ resume' = [resume EXCEPT !.phase = "replyRetired"]
               ELSE /\ db' = [db EXCEPT !.beats = @ \cup {resume.name}]
                    /\ resume' = [resume EXCEPT !.phase = "reply"]
        ELSE /\ db' = db
             /\ resume' = [resume EXCEPT !.phase = "replyBad"]
  /\ staleReconnect' = (staleReconnect \/
       (resume'.phase = "reply" /\ MovedByOther(resume.name)))
  /\ UNCHANGED <<clients, move, release>>

RejectRetiredValidation ==
  /\ resume.phase = "replyRetired" /\ ~resume.stale /\ ~clients[Peer].closing
  /\ resume' = ResumeDone
  /\ UNCHANGED <<db, clients, move, release, staleReconnect>>

RetryValidation ==
  /\ resume.phase = "replyBad" /\ ~resume.stale /\ ~clients[Peer].closing
  /\ resume' = IF ~resume.retry
               THEN [resume EXCEPT !.phase = "idle", !.name = None,
                                   !.stale = FALSE, !.retry = TRUE]
               ELSE ResumeDone
  /\ UNCHANGED <<db, clients, move, release, staleReconnect>>

PublishResume ==
  /\ resume.phase = (IF Current THEN "reply" ELSE "bind")
  /\ (Legacy \/ ~resume.stale)
  /\ (~Current \/ ~clients[Peer].closing)
  /\ clients' = [clients EXCEPT ![Peer] =
        IF Current THEN StartTimer([@ EXCEPT !.name = resume.name],
                                   resume.name, None)
        ELSE [@ EXCEPT !.name = resume.name]]
  /\ resume' = IF Current THEN ResumeDone ELSE [resume EXCEPT !.phase = "finish"]
  /\ staleReconnect' = (staleReconnect \/ (~Current /\ MovedByOther(resume.name)))
  /\ UNCHANGED <<db, move, release>>

\* The older versions publish before awaiting continuity. On return they
\* start the timer using the name held then, not the old read's name.
FinishResume ==
  /\ resume.phase = "finish"
  /\ (Legacy \/ ~resume.stale)
  /\ clients' = [clients EXCEPT ![Peer] =
        IF @.name = None THEN @ ELSE StartTimer(@, @.name, "resumeBeat")]
  /\ resume' = ResumeDone
  /\ UNCHANGED <<db, move, release, staleReconnect>>

BeginAdoption(i) ==
  LET candidate == Current /\ i = Peer /\ clients[i].name = None
                   /\ resume.phase \in {"validate", "reply", "replyBad", "replyRetired"}
                   /\ ~resume.stale /\ resume.name = Source
  IN
  /\ move.phase = "idle" /\ ~clients[i].closing
  /\ (clients[i].name = Source \/ candidate)
  /\ move' = [phase |-> "sent", actor |-> i, candidate |-> candidate]
  /\ clients' = [clients EXCEPT ![i] = Send(@, "adopt", None)]
  /\ UNCHANGED <<db, resume, release, staleReconnect>>

CommitAdoption ==
  /\ move.phase = "sent"
  /\ AtHead(move.actor, "adopt")
  /\ IF Valid(Source) /\ db.lease /\ ~db.retired
        THEN /\ db' = [db EXCEPT !.name = Target, !.member = Target,
                                  !.beats = @ \ {Source}, !.movedBy = move.actor]
             /\ move' = [move EXCEPT !.phase = "reply"]
        ELSE /\ db' = db
             /\ move' = MoveDone
  /\ clients' = [clients EXCEPT ![move.actor].fifo = Tail(@)]
  /\ UNCHANGED <<resume, release, staleReconnect>>

ReplyAdoption ==
  LET i == move.actor
      c == clients[i]
      liveCandidate == move.candidate
                       /\ resume.phase \in {"validate", "reply", "replyBad", "replyRetired"}
                       /\ ~resume.stale /\ resume.name = Source
      bind == Legacy \/ c.name # None \/ liveCandidate
      adopted == [c EXCEPT !.name = Target,
                            !.owned = IF Legacy /\ c.name = None
                                      THEN @ ELSE Target,
                            !.retained = None]
  IN
  /\ move.phase = "reply"
  /\ clients' = [clients EXCEPT ![i] =
        IF bind
          THEN IF Current /\ c.closing THEN adopted
               ELSE StartTimer(adopted, Target, "adoptionBeat")
          ELSE [c EXCEPT !.owned = None, !.retained = Target]]
  /\ resume' = IF i = Peer /\ bind /\ ~Legacy
                  /\ resume.phase \notin {"idle", "done"}
               THEN [resume EXCEPT !.stale = TRUE] ELSE resume
  /\ move' = MoveDone
  /\ UNCHANGED <<db, release, staleReconnect>>

\* Either transport can take the one shutdown. It stops timers and
\* leaves already submitted Redis work in flight.
Shutdown(i) ==
  /\ \A j \in Clients: ~clients[j].closing
  /\ clients' = [clients EXCEPT ![i].closing = TRUE, ![i].timer = None]
  /\ UNCHANGED <<db, resume, move, release, staleReconnect>>

\* One teardown. With one session, ownership is a tracked name separate
\* from the current binding. Newer releases await any local adoption.
\* Retained cleanup checks the recorded name; primary cleanup uses the sid.
BeginRelease(i) ==
  LET c == clients[i]
      name == IF c.owned # None THEN c.owned
              ELSE IF c.retained = db.name THEN c.retained ELSE None
  IN
  /\ release.phase = "idle" /\ ~c.closing
  /\ (Legacy \/ move.actor # i \/ move.phase \notin {"sent", "reply"})
  /\ release' = IF name = None THEN ReleaseDone
                 ELSE [phase |-> "heartbeat", name |-> name, actor |-> i]
  /\ clients' = [clients EXCEPT ![i] =
        [c EXCEPT !.name = IF c.owned \in {None, c.name} THEN None ELSE @,
                  !.owned = None, !.retained = None, !.timer = None,
                  !.fifo = IF name = None THEN @
                           ELSE Append(@, Cmd("releaseHeartbeat", name))]]
  /\ resume' = IF i = Peer /\ ~Legacy
                  /\ resume.phase \notin {"idle", "done"}
               THEN [resume EXCEPT !.stale = TRUE] ELSE resume
  /\ UNCHANGED <<db, move, staleReconnect>>

ReleaseHeartbeat ==
  /\ release.phase = "heartbeat"
  /\ AtHead(release.actor, "releaseHeartbeat")
  /\ db' = IF Legacy \/ ~Retired(release.name)
           THEN [db EXCEPT !.beats = @ \ {release.name},
                           !.member = IF @ = release.name THEN None ELSE @]
           ELSE db
  /\ release' = [release EXCEPT !.phase = "closeReady"]
  /\ clients' = [clients EXCEPT ![release.actor].fifo = Tail(@)]
  /\ UNCHANGED <<resume, move, staleReconnect>>

SendClose ==
  /\ release.phase = "closeReady" /\ ~clients[release.actor].closing
  /\ release' = [release EXCEPT !.phase = "close"]
  /\ clients' = [clients EXCEPT ![release.actor] = Send(@, "close", None)]
  /\ UNCHANGED <<db, resume, move, staleReconnect>>

CloseSession ==
  /\ release.phase = "close"
  /\ AtHead(release.actor, "close")
  /\ db' = IF db.name = None THEN db
           ELSE IF ~Legacy /\ Retired(db.name)
                THEN [db EXCEPT !.lease = FALSE]
                ELSE [db EXCEPT !.name = None, !.member = None,
                                !.lease = FALSE]
  /\ release' = ReleaseDone
  /\ clients' = [clients EXCEPT ![release.actor].fifo = Tail(@)]
  /\ UNCHANGED <<resume, move, staleReconnect>>

Next ==
  \/ Retire \/ Expire \/ RefreshLease
  \/ ReadSession \/ ReadRetirement \/ ResumeChanged \/ ValidateResume
  \/ RetryValidation \/ RejectRetiredValidation \/ PublishResume \/ FinishResume
  \/ CommitAdoption \/ ReplyAdoption
  \/ ReleaseHeartbeat \/ SendClose \/ CloseSession
  \/ \E i \in Clients:
       PeriodicBeat(i) \/ CommitBeat(i) \/ BeginAdoption(i)
       \/ Shutdown(i) \/ BeginRelease(i)

Spec == Init /\ [][Next]_vars

NoRetiredHeartbeat == ~db.retired \/ Source \notin db.beats
NoRetiredLease == ~(db.retired /\ db.name = Source /\ db.lease)
RetiredSessionPreserved == ~db.retired \/ Valid(Source)
NoSourceHeartbeatAfterMove ==
  db.name # Target \/ Source \notin db.beats
NoTimerAfterShutdown ==
  \A i \in Clients: clients[i].closing => clients[i].timer = None

PeerAddressValidAtFinalCheck == ~staleReconnect

\* Cached ensure hits, continuity data, extra sessions, explicit close and
\* unregister, undo, failures, and quit completion are outside this slice.
\* Retirement readiness, lease/heartbeat TTLs and network latency are
\* abstract orderings. A running heartbeat timer stands in for enabled
\* lease refresh. Target retirement is outside this slice. Teardown
\* collapses the close lookup and mutation. Reads, validation and lease
\* refresh combine submission and execution at an empty local FIFO.
\* Each FIFO has at most one outstanding periodic beat, one command per
\* one-shot adoption and release, and at most two timer-start beats.
\* Repeated periodic submissions coalesce while one is outstanding.
=============================================================================
