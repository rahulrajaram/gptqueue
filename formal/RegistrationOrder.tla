-------------------------- MODULE RegistrationOrder --------------------------
EXTENDS Naturals

CONSTANT Revision
ASSUME Revision \in {"c606011", "bdaec76"}

Calls == {"A", "B"}
None == "none"
Host == "hostIdentity"
Sources == {"none", "registration", "channel", "host"}
Rank == [s \in Sources |-> CASE s = "host" -> 3
                             [] s = "channel" -> 2
                             [] s = "registration" -> 1
                             [] OTHER -> 0]

\* One open client, initially unbound, with distinct names and sessions
\* represented by A and B. An existing host identity is optional. Session
\* creation, any rename/release work, and all modeled publications succeed.
\* Publish abstracts the asynchronous publishRegistration operation, whose
\* completion can be gated independently per call as in the regression test.
VARIABLES source, initialIdentity, calls, held, adopted, adoptedStamp, notified
vars == <<source, initialIdentity, calls, held, adopted, adoptedStamp, notified>>

Source(id) == CASE id = None -> "none"
               [] id = Host -> "host"
               [] OTHER -> source[id]

Init ==
    /\ source \in [Calls -> {"none", "registration", "channel"}]
    /\ initialIdentity \in {None, Host}
    /\ calls = [c \in Calls |-> [phase |-> "idle", start |-> 0, commit |-> 0,
                                 stamp |-> 0]]
    /\ held = None
    /\ adopted = initialIdentity
    /\ adoptedStamp = 0
    /\ notified = {}

Start(c) ==
    /\ calls[c].phase = "idle"
    /\ LET order == IF (\A d \in Calls : calls[d].start = 0) THEN 1 ELSE 2
       IN calls' = [calls EXCEPT ![c].phase = "started", ![c].start = order,
                       ![c].stamp = IF Revision = "c606011" THEN order ELSE 0]
    /\ UNCHANGED <<source, initialIdentity, held, adopted, adoptedStamp, notified>>

Commit(c) ==
    /\ calls[c].phase = "started"
    /\ LET order == IF held = None THEN 1 ELSE 2
       IN calls' = [calls EXCEPT ![c].phase = "committed", ![c].commit = order,
                       ![c].stamp = IF Revision = "bdaec76" THEN order ELSE @]
    /\ held' = c
    /\ UNCHANGED <<source, initialIdentity, adopted, adoptedStamp, notified>>

Publish(c) ==
    /\ calls[c].phase = "committed"
    /\ calls' = [calls EXCEPT ![c].phase = "published"]
    /\ UNCHANGED <<source, initialIdentity, held, adopted, adoptedStamp, notified>>

PublishReply(c) ==
    /\ calls[c].phase = "published"
    \* Adoption runs even if a newer binding has superseded this call.
    /\ LET incoming == Rank[source[c]]
           current == Rank[Source(adopted)]
           accept == incoming > 0 /\
                     (incoming > current \/ (incoming = current /\ calls[c].stamp >= adoptedStamp))
       IN /\ adopted' = IF accept THEN c ELSE adopted
          /\ adoptedStamp' = IF accept THEN calls[c].stamp ELSE adoptedStamp
    /\ calls' = [calls EXCEPT ![c].phase = "mailbox"]
    /\ UNCHANGED <<source, initialIdentity, held, notified>>

MailboxReply(c) ==
    /\ calls[c].phase = "mailbox"
    \* Only the held registration can enter the continuity refresh path.
    /\ calls' = [calls EXCEPT ![c].phase = IF held = c THEN "refresh" ELSE "return"]
    /\ UNCHANGED <<source, initialIdentity, held, adopted, adoptedStamp, notified>>

Reply(c) ==
    /\ calls[c].phase \in {"refresh", "return"}
    \* Restrict to overlapping calls: both must have started by the first return.
    /\ \A d \in Calls : calls[d].start > 0
    /\ calls' = [calls EXCEPT ![c].phase = "done"]
    \* With distinct sessions and no reconnect, holding c implies its fence is current.
    /\ notified' = IF held = c /\ calls[c].phase = "refresh"
                   THEN notified \cup {c} ELSE notified
    /\ UNCHANGED <<source, initialIdentity, held, adopted, adoptedStamp>>

Eligible == {c \in Calls : source[c] # "none" /\
                           calls[c].phase \in {"mailbox", "refresh", "return", "done"}}
Candidates == Eligible \cup {initialIdentity}

Settled == \A c \in Calls : calls[c].phase = "done"

Next ==
    \E c \in Calls :
        Start(c) \/ Commit(c) \/ Publish(c) \/ PublishReply(c) \/ MailboxReply(c) \/ Reply(c)

Spec == Init /\ [][Next]_vars

BindingTracksLatestCommit ==
    IF held = None THEN \A c \in Calls : calls[c].commit = 0
    ELSE /\ calls[held].commit > 0
         /\ \A c \in Calls : calls[c].commit <= calls[held].commit

SourcePrecedence ==
    /\ adopted \in Candidates
    /\ \A id \in Candidates : Rank[Source(adopted)] >= Rank[Source(id)]

LatestCommitWinsWithinSource ==
    \A c \in Eligible :
        IF source[c] = Source(adopted)
        THEN adopted \in Calls /\ calls[c].commit <= calls[adopted].commit
        ELSE TRUE

SettledIdentityMatchesBinding ==
    (Settled /\ initialIdentity = None /\ source["A"] = source["B"] /\ source["A"] # "none")
        => adopted = held

DiagnosticNeverSettled ==
    ~(Settled /\ initialIdentity = None /\ source["A"] = "registration"
      /\ source["B"] = "registration" /\ calls["A"].start # calls["A"].commit)

=============================================================================
