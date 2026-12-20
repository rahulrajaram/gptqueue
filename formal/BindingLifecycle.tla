-------------------------- MODULE BindingLifecycle --------------------------
CONSTANT Revision
ASSUME Revision \in {"41b1fcf", "dd3aec5", "bdaec76", "fenced"}

VARIABLE lifecycle

Legacy == Revision = "41b1fcf"
Fenced == Revision = "fenced"
Current == Revision = "bdaec76" \/ Fenced
Sessions == {"A", "B"}
Empty == "-"
NoAddress == <<Empty, Empty>>
Address(id, name) == <<id, name>>
Id(address) == address[1]
Name(address) == address[2]
MovedName(id) == IF id = "A" THEN "adopted-A" ELSE "adopted-B"

NoResume == [id |-> Empty, phase |-> "idle", read |-> Empty,
             observed |-> Empty, fresh |-> FALSE, retry |-> FALSE]
NoClose == [phase |-> "idle", target |-> NoAddress, owned |-> NoAddress]
NoAdoption == [phase |-> "idle", source |-> NoAddress, fresh |-> FALSE,
               cleanup |-> NoAddress]
NoRelease == [phase |-> "idle", owned |-> NoAddress, held |-> NoAddress]

Init ==
    lifecycle = [held |-> Address("A", "a"), mode |-> "owned",
                 owned |-> Address("A", "a"), retained |-> NoAddress,
                 durable |-> [id \in Sessions |-> IF id = "A" THEN "a" ELSE "b"],
                 authority |-> {"A"},
                 resume |-> NoResume, close |-> NoClose,
                 adoption |-> NoAdoption, release |-> NoRelease,
                 violations |-> {}]

s == lifecycle

\* Pending operations only compare a captured generation with the current one.
\* A transition can invalidate that comparison without counting generations.
Invalidate(state) ==
    [state EXCEPT !.resume.fresh = FALSE, !.adoption.fresh = FALSE]

Bind(state, address, mode) ==
    [Invalidate(state) EXCEPT !.held = address, !.mode = mode]

Flag(state, condition, violation) ==
    IF condition THEN [state EXCEPT !.violations = @ \cup {violation}]
    ELSE state

Delete(state, address) ==
    IF Id(address) = Empty THEN state
    ELSE [state EXCEPT !.durable[Id(address)] = Empty]

\* Retained cleanup checks the recorded name. Failures and retries of cleanup
\* are outside this model, so the lookup and successful close are grouped.
DrainRetained(state) ==
    LET entry == state.retained
        drained == [state EXCEPT !.retained = NoAddress]
    IN  IF entry = NoAddress THEN drained
        ELSE IF state.durable[Id(entry)] = Name(entry)
             THEN Delete(drained, entry) ELSE drained

BeginResume(id) ==
    /\ s.resume = NoResume
    /\ lifecycle' = [s EXCEPT !.resume =
         [NoResume EXCEPT !.id = id, !.phase = "read", !.fresh = TRUE]]

ReadResume ==
    /\ s.resume.phase = "read"
    /\ lifecycle' = [s EXCEPT !.resume.phase = "reply",
                              !.resume.read = s.durable[s.resume.id]]

\* Redis observes the address when validation executes. The reply can arrive
\* after a move or deletion, while the local generation is still current.
ValidateResume ==
    /\ s.resume.phase = "validate"
    /\ LET live == s.durable[s.resume.id]
       IN lifecycle' = [s EXCEPT !.resume.observed = live,
                                 !.resume.phase = IF s.resume.read = live
                                                  THEN "validated" ELSE "rejected"]

\* The legacy path publishes the read result directly. dd3aec5 checks the
\* binding generation around reads. bdaec76 checks it again at validation
\* reply delivery. This models the full-read path of a same-session retry.
FinishResume ==
    /\ s.resume.phase \in {"reply", "validated", "rejected"}
    /\ LET r == s.resume
           expectedName == IF Current THEN r.observed ELSE s.durable[r.id]
           retry == [NoResume EXCEPT !.phase = "read", !.id = r.id,
                                      !.fresh = TRUE, !.retry = TRUE]
           done == [s EXCEPT !.resume = NoResume]
           next ==
               IF ~Legacy /\ ~r.fresh
               THEN IF ~r.retry /\ Id(s.held) = r.id
                    THEN [s EXCEPT !.resume = retry] ELSE done
               ELSE IF r.read = Empty THEN done
               ELSE IF Current /\ r.phase = "reply"
                    THEN [s EXCEPT !.resume.phase = "validate"]
               ELSE IF r.phase = "rejected"
                    THEN IF r.retry THEN done ELSE [s EXCEPT !.resume = retry]
                    ELSE Flag(Bind(done, Address(r.id, r.read), "borrowed"),
                              r.read # expectedName, "stale resume")
       IN lifecycle' = Flag(next,
            ~r.fresh /\ (next.held # s.held \/ next.mode # s.mode \/ next.owned # s.owned),
            "resume clobber")

BeginClose ==
    /\ s.close = NoClose
    /\ s.held # NoAddress
    /\ lifecycle' = [DrainRetained(s) EXCEPT !.close =
         [phase |-> "close", target |-> s.held,
          owned |-> IF Current THEN NoAddress ELSE s.owned]]

\* The fenced Lua close compares the captured name and deletes atomically.
\* Historical closes delete by captured ID even after that session moves.
CloseRecord ==
    /\ s.close.phase = "close"
    /\ LET target == s.close.target
           next == IF Fenced /\ s.durable[Id(target)] # Name(target)
                   THEN s ELSE Delete(s, target)
       IN lifecycle' = [next EXCEPT !.close.phase = "reply"]

FinishClose ==
    /\ s.close.phase = "reply"
    /\ LET target == s.close.target
           matches == s.held = target
           consume == IF Current THEN s.owned = target ELSE s.close.owned = target
           owned == IF consume THEN NoAddress ELSE s.owned
           base == [s EXCEPT !.close = [NoClose EXCEPT !.phase = "done",
                                                       !.target = target],
                             !.owned = owned,
                             !.retained = IF Current /\ @ = target THEN NoAddress ELSE @]
           next == IF ~Current \/ matches
                   THEN Bind(base, NoAddress, IF owned = NoAddress THEN Empty ELSE "owned")
                   ELSE IF owned = NoAddress /\ s.mode = "owned"
                        THEN [base EXCEPT !.mode = Empty] ELSE base
       IN lifecycle' = Flag(next,
            (~matches /\ s.held # NoAddress /\ next.held # s.held) \/
            (s.owned # NoAddress /\ s.owned # target /\ next.owned # s.owned),
            "close clobber")

BeginAdoption ==
    /\ s.adoption = NoAdoption
    /\ Id(s.held) \in Sessions
    /\ lifecycle' = [s EXCEPT !.adoption =
         [NoAdoption EXCEPT !.phase = "move", !.source = s.held, !.fresh = TRUE]]

MoveRecord ==
    /\ s.adoption.phase = "move"
    /\ LET source == s.adoption.source
           id == Id(source)
       IN lifecycle' =
            IF s.durable[id] = Name(source)
            THEN [s EXCEPT !.durable[id] = MovedName(id),
                           !.authority = @ \cup {id}, !.adoption.phase = "reply"]
            ELSE [s EXCEPT !.adoption = [NoAdoption EXCEPT !.phase = "done"]]

\* Check the reply output and latch failures. Later cleanup may drain retained.
AdoptionReplyChecked(before, after) ==
    LET id == Id(before.adoption.source)
        adopted == Address(id, MovedName(id))
        stale == ~before.adoption.fresh /\ Id(before.held) # id
        expectedOwned == IF Id(before.owned) = id THEN NoAddress ELSE before.owned
        expectedMode == IF Current /\ before.mode = "owned" /\ expectedOwned = NoAddress
                        THEN Empty ELSE before.mode
        installedWrong == after.held # adopted \/ after.owned # adopted \/ after.mode # "owned"
    IN Flag(Flag(after,
                 (~stale \/ (Legacy /\ Id(before.held) \in Sessions)) /\ installedWrong,
                 "adoption clobber"),
            stale /\ (after.held # before.held \/ after.owned # expectedOwned \/
                       after.mode # expectedMode \/ after.retained # adopted),
            "stale adoption reply")

FinishAdoption ==
    /\ s.adoption.phase = "reply"
    /\ LET sourceId == Id(s.adoption.source)
           target == MovedName(sourceId)
           adopted == Address(sourceId, target)
           install == s.adoption.fresh \/ Id(s.held) = sourceId
           \* 41b1fcf assigns the target name even when the current ID is absent.
           actual == IF Legacy THEN Address(Id(s.held), target) ELSE adopted
           cleanup == IF Id(s.owned) # Id(actual) THEN s.owned ELSE NoAddress
           done == [NoAdoption EXCEPT !.phase = "done"]
           base == [s EXCEPT !.adoption = done]
           next ==
               IF Legacy /\ Id(s.held) = Empty THEN Bind(base, actual, s.mode)
               ELSE IF Legacy \/ install
                THEN [Bind(base, actual, "owned") EXCEPT !.owned = actual,
                           !.adoption = IF cleanup = NoAddress THEN done ELSE
                               [NoAdoption EXCEPT !.phase = "cleanup", !.cleanup = cleanup]]
                ELSE LET owned == IF Id(s.owned) = sourceId THEN NoAddress ELSE s.owned
                     IN [base EXCEPT !.retained = adopted, !.owned = owned,
                                     !.mode = IF Current /\ s.mode = "owned" /\
                                                 owned = NoAddress THEN Empty ELSE @]
       IN lifecycle' = AdoptionReplyChecked(s, next)

FinishSuperseded ==
    /\ s.adoption.phase = "cleanup"
    /\ lifecycle' = [Delete(s, s.adoption.cleanup) EXCEPT !.adoption =
                         [NoAdoption EXCEPT !.phase = "done"]]

BeginRelease ==
    /\ s.release = NoRelease
    /\ (Legacy \/ s.adoption.phase \in {"idle", "done"})
    /\ LET owned == s.owned
           clear == owned = NoAddress \/ s.held = owned
           detached == [s EXCEPT !.owned = NoAddress, !.mode = Empty]
           localChange ==
               IF Current THEN Bind(detached, IF clear THEN NoAddress ELSE s.held, Empty)
               ELSE IF Legacy THEN detached ELSE Invalidate(detached)
           held == IF ~Current /\ owned = NoAddress THEN s.held ELSE NoAddress
       IN lifecycle' = [DrainRetained(localChange) EXCEPT !.release =
                           [phase |-> "drained", owned |-> owned, held |-> held]]

FinishRelease ==
    /\ s.release.phase = "drained"
    /\ LET owned == s.release.owned
           clear == ~Current /\ (owned = NoAddress \/ s.held = owned)
           base == [Delete(s, owned) EXCEPT !.release =
                     [NoRelease EXCEPT !.phase = "done"]]
           next == IF clear THEN Bind(base, NoAddress, s.mode) ELSE base
       IN lifecycle' =
           Flag(Flag(next, clear /\ owned = NoAddress /\ s.held # NoAddress /\
                           s.held # s.release.held,
                     "release clobber"),
                Id(owned) \in (Sessions \ s.authority), "foreign release")

\* The original name can be captured only before the move. With resume and
\* release idle, a completed close and installed adoption isolate this race.
AdoptedAfterStaleClose(id) ==
    LET adopted == Address(id, MovedName(id))
        original == Address(id, IF id = "A" THEN "a" ELSE "b")
    IN  /\ s.close.phase = "done"
        /\ s.close.target = original
        /\ s.adoption.phase = "done"
        /\ s.resume = NoResume
        /\ s.release = NoRelease
        /\ s.held = adopted
        /\ s.owned = adopted
        /\ s.mode = "owned"

Next ==
    \/ \E id \in Sessions : BeginResume(id)
    \/ ReadResume
    \/ ValidateResume
    \/ FinishResume
    \/ BeginClose
    \/ CloseRecord
    \/ FinishClose
    \/ BeginAdoption
    \/ MoveRecord
    \/ FinishAdoption
    \/ FinishSuperseded
    \/ BeginRelease
    \/ FinishRelease

ClosePreservesOtherIdentity == "close clobber" \notin s.violations
\* For bdaec76, ResumeCommitsLiveAddress refers to linearization at successful
\* Redis validation. Return-time freshness is outside this invariant.
ResumeCommitsLiveAddress == "stale resume" \notin s.violations
ResumePreservesNewBinding == "resume clobber" \notin s.violations
AdoptionBindsTransferredSession == "adoption clobber" \notin s.violations
StaleAdoptionPreservesBindingAndRetainsRegistration == "stale adoption reply" \notin s.violations
ReleasePreservesNewBinding == "release clobber" \notin s.violations
ReleaseClosesOnlyOwnedSessions == "foreign release" \notin s.violations
OwnedModeTracksRegistration == s.mode = "owned" => s.owned # NoAddress
AdoptedSessionSurvivesClose ==
    \A id \in Sessions : AdoptedAfterStaleClose(id) => s.durable[id] = MovedName(id)

Spec == Init /\ [][Next]_lifecycle

DiagnosticNoAdoptionSurvivingStaleClose ==
    ~\E id \in Sessions : AdoptedAfterStaleClose(id) /\ s.durable[id] = MovedName(id)
=============================================================================
