------------------------- MODULE RuntimePublication -------------------------
EXTENDS Naturals

CONSTANT Revision
ASSUME Revision \in {"dd3aec5", "c606011"}

Fixed == Revision = "c606011"
Old == "old"
New == "replacement"
NoMapping == "none"

\* One client and name, with a live replacement session and background refresh
\* enabled. Both declarations have the same source rank. Start after the
\* provisional registry write and local registration bind, with the audited
\* publish queued. Reconnect targets that same bound session.
\* A declaration represents its continuity key/value pair. Proof also carries
\* the registry value. Older continuity keys can remain and are not consulted.
\* Session and heartbeat checks succeed. Exclude timers, expiry and other
\* writers. Redis executes commands in issue order, with independent delivery
\* of replies to the modeled continuations.
VARIABLES registry, proof, identity, mapping, generation, registration, resume
vars == <<registry, proof, identity, mapping, generation, registration, resume>>

Proof(value, declaration) == [value |-> value, declaration |-> declaration]

Init ==
    /\ registry = "provisional"
    /\ proof = Proof("previous", Old)
    /\ identity = Old
    /\ mapping = NoMapping
    /\ generation = 0
    /\ registration = [phase |-> "publishQueued", generation |-> 0]
    /\ resume = [phase |-> "idle", captured |-> Old, before |-> NoMapping,
                 generation |-> 0, result |-> NoMapping, beforeRefresh |-> FALSE]

Publish ==
    /\ registration.phase = "publishQueued"
    /\ registry' = "published"
    /\ proof' = Proof("published", New)
    /\ registration' = [registration EXCEPT !.phase = "publishReply"]
    /\ UNCHANGED <<identity, mapping, generation, resume>>

Adopt ==
    /\ registration.phase = (IF Fixed THEN "publishReply" ELSE "mailboxReply")
    /\ identity' = New
    /\ mapping' = IF Fixed /\ mapping = Old THEN NoMapping ELSE mapping
    /\ registration' = IF Fixed
                       THEN [registration EXCEPT !.phase = "mailboxReply"]
                       ELSE [phase |-> "refreshQueued", generation |-> generation]
    /\ UNCHANGED <<registry, proof, generation, resume>>

Mailbox ==
    /\ registration.phase = (IF Fixed THEN "mailboxReply" ELSE "publishReply")
    /\ registration' = IF Fixed
                       THEN [phase |-> "refreshQueued", generation |-> generation]
                       ELSE [registration EXCEPT !.phase = "mailboxReply"]
    /\ UNCHANGED <<registry, proof, identity, mapping, generation, resume>>

StartReconnect ==
    \* The same connection reads the session before capturing identity.
    /\ registry = "published"
    /\ resume.phase = "idle"
    /\ generation' = IF Fixed THEN generation ELSE generation + 1
    /\ mapping' = IF Fixed THEN mapping ELSE NoMapping
    /\ resume' = [phase |-> "recordQueued", captured |-> identity,
                   before |-> mapping, generation |-> generation',
                   result |-> NoMapping,
                   beforeRefresh |-> registration.phase \notin
                                      {"refreshQueued", "refreshReply", "done"}]
    /\ UNCHANGED <<registry, proof, identity, registration>>

RecordReconnect ==
    /\ resume.phase = "recordQueued"
    /\ registry = "published"
    /\ (registration.phase # "refreshQueued" \/ resume.beforeRefresh)
    /\ LET refused == Fixed /\ proof.value = registry
                              /\ proof.declaration # resume.captured
           result == IF refused THEN NoMapping ELSE resume.captured
       IN /\ proof' = IF refused THEN proof ELSE Proof(registry, result)
          /\ resume' = [resume EXCEPT !.phase = "recordReply", !.result = result]
    /\ UNCHANGED <<registry, identity, mapping, generation, registration>>

ReconnectRecordReply ==
    /\ Fixed
    /\ resume.phase = "recordReply"
    /\ resume' = [resume EXCEPT !.phase = "heartbeatReply"]
    /\ UNCHANGED <<registry, proof, identity, mapping, generation, registration>>

FinishReconnect ==
    /\ resume.phase = (IF Fixed THEN "heartbeatReply" ELSE "recordReply")
    /\ generation' = IF Fixed THEN generation + 1 ELSE generation
    /\ mapping' = IF ~Fixed THEN
                     IF resume.generation = generation THEN resume.result ELSE mapping
                   ELSE IF resume.captured = identity /\ resume.result # NoMapping THEN
                     resume.result
                   ELSE IF mapping # resume.before THEN mapping ELSE NoMapping
    /\ resume' = [resume EXCEPT !.phase = "done"]
    /\ UNCHANGED <<registry, proof, identity, registration>>

RecordRefresh ==
    /\ registration.phase = "refreshQueued"
    /\ (resume.phase # "recordQueued" \/ ~resume.beforeRefresh)
    /\ proof' = Proof(registry, New)
    /\ registration' = [registration EXCEPT !.phase = "refreshReply"]
    /\ UNCHANGED <<registry, identity, mapping, generation, resume>>

FinishRefresh ==
    /\ registration.phase = "refreshReply"
    /\ mapping' = IF generation = registration.generation \/ (Fixed /\ mapping = NoMapping)
                  THEN New ELSE mapping
    /\ registration' = [registration EXCEPT !.phase = "done"]
    /\ UNCHANGED <<registry, proof, identity, generation, resume>>

Next ==
    \/ Publish \/ Adopt \/ Mailbox \/ StartReconnect \/ RecordReconnect
    \/ ReconnectRecordReply \/ FinishReconnect \/ RecordRefresh \/ FinishRefresh

Spec == Init /\ [][Next]_vars

PublishedProof == registry = "published" => proof = Proof(registry, New)
LocalMappingCurrent == mapping = NoMapping \/ mapping = identity
SettledPublication ==
    (registration.phase = "done" /\ resume.phase = "done") =>
        /\ identity = New
        /\ mapping = New
        /\ proof = Proof(registry, New)

DiagnosticNeverSettled == ~(registration.phase = "done" /\ resume.phase = "done")

=============================================================================
