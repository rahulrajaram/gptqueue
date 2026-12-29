---------------------------- MODULE ForkDelivery ----------------------------
EXTENDS Naturals
CONSTANT Revision
ASSUME Revision \in {"sessionOnly", "checked"}

\* A child calls the shared server. The caller's actual origin (child),
\* presented session owner and declared return mailbox are separate facts.
Parent == "parent"
Child == "child"
None == "none"
VARIABLES registered, route, presented, expected, sender, taskAck, reply, notice, settled
vars == <<registered, route, presented, expected, sender, taskAck, reply, notice, settled>>

Init ==
    /\ registered = FALSE /\ route = "absent"
    /\ presented = Parent /\ expected = None /\ sender = None
    /\ taskAck = FALSE /\ reply = None /\ notice = None /\ settled = None

Attach ==
    /\ ~registered /\ sender = None
    /\ registered' = TRUE /\ route' = "starting"
    /\ UNCHANGED <<presented, expected, sender, taskAck, reply, notice, settled>>

CheckRoute ==
    /\ route = "starting"
    /\ route' \in {"ready", "gone"}
    /\ UNCHANGED <<registered, presented, expected, sender, taskAck, reply, notice, settled>>

Select ==
    /\ sender = None
    /\ presented' \in IF registered THEN {Parent, Child} ELSE {Parent}
    /\ expected' \in {None, Parent, Child}
    /\ UNCHANGED <<registered, route, sender, taskAck, reply, notice, settled>>

Send ==
    /\ sender = None
    /\ presented = Parent \/ (registered /\ route # "gone")
    /\ Revision = "sessionOnly" \/ expected = presented
    /\ sender' = presented
    /\ UNCHANGED <<registered, route, presented, expected, taskAck, reply, notice, settled>>

\* Settling the task and sending a correlated reply are independent.
AckTask ==
    /\ sender # None /\ ~taskAck /\ taskAck' = TRUE
    /\ UNCHANGED <<registered, route, presented, expected, sender, reply, notice, settled>>

Respond ==
    /\ sender # None /\ reply = None /\ reply' = sender
    /\ UNCHANGED <<registered, route, presented, expected, sender, taskAck, notice, settled>>

Wake ==
    /\ reply # None /\ notice = None
    /\ reply = Parent \/ route = "ready"
    /\ notice' = reply
    /\ UNCHANGED <<registered, route, presented, expected, sender, taskAck, reply, settled>>

AckReply ==
    /\ notice # None /\ settled = None /\ settled' = notice
    /\ UNCHANGED <<registered, route, presented, expected, sender, taskAck, reply, notice>>

Next == Attach \/ CheckRoute \/ Select \/ Send \/ AckTask \/ Respond \/ Wake \/ AckReply

DeclarationRequired == sender # None => expected # None
SenderMatches == sender # None /\ expected # None => sender = expected
IndependentChildReturn == expected = Child => settled # Parent
ReplyToSender == reply # None => reply = sender
ChildWakeRequiresRoute == notice = Child => route = "ready" /\ reply = Child

\* Reachability controls include two known limitations of the current guard.
DiagnosticNoRoundTrip == ~(taskAck /\ settled = Child)
DiagnosticNoCopiedPair == ~(expected = Parent /\ settled = Parent)
DiagnosticNoStrandedReply == ~(taskAck /\ reply = Child /\ route = "gone")
DiagnosticTaskAckImpliesReply == taskAck => reply # None
=============================================================================
