------------------------- MODULE BridgeDelivery -------------------------
EXTENDS Naturals
CONSTANT Revision
VARIABLES localState, localEpoch, bridgeState, queueHead, wakeSent, wakeEpoch,
          wakeAttempts, claimed, settled, reconnected, wokeArchived, claimedForeign, stranded
vars == <<localState, localEpoch, bridgeState, queueHead, wakeSent, wakeEpoch,
          wakeAttempts, claimed, settled, reconnected, wokeArchived, claimedForeign, stranded>>

Init ==
    /\ localState = "live" /\ localEpoch = 1 /\ bridgeState = "ready"
    /\ queueHead = "none" /\ wakeSent = FALSE /\ wakeEpoch = 0 /\ wakeAttempts = 0
    /\ claimed = FALSE /\ settled = FALSE /\ reconnected = FALSE
    /\ wokeArchived = FALSE /\ claimedForeign = FALSE /\ stranded = FALSE

EnqueuePeer ==
    /\ queueHead = "none" /\ ~claimed /\ ~settled
    /\ queueHead' = "peer"
    /\ UNCHANGED <<localState, localEpoch, bridgeState, wakeSent, wakeEpoch,
                   wakeAttempts, claimed, settled, reconnected, wokeArchived, claimedForeign, stranded>>

EnqueueForeign ==
    /\ queueHead = "none" /\ ~claimed /\ ~settled
    /\ queueHead' = "foreign"
    /\ UNCHANGED <<localState, localEpoch, bridgeState, wakeSent, wakeEpoch,
                   wakeAttempts, claimed, settled, reconnected, wokeArchived, claimedForeign, stranded>>

LocalCrash ==
    /\ localState = "live"
    /\ localState' = "restarting"
    /\ bridgeState' = IF Revision = "ephemeral" THEN "dead" ELSE bridgeState
    /\ UNCHANGED <<localEpoch, queueHead, wakeSent, wakeEpoch,
                   wakeAttempts, claimed, settled, reconnected, wokeArchived, claimedForeign, stranded>>

LocalRestart ==
    /\ localState = "restarting" /\ localEpoch < 3
    /\ localEpoch' = localEpoch + 1
    /\ localState' = "live"
    /\ wakeSent' = IF Revision = "supervised" THEN FALSE ELSE wakeSent
    /\ wakeEpoch' = IF Revision = "supervised" THEN 0 ELSE wakeEpoch
    /\ wakeAttempts' = IF Revision = "supervised" THEN 0 ELSE wakeAttempts
    /\ UNCHANGED <<bridgeState, queueHead, claimed, settled, reconnected, wokeArchived, claimedForeign, stranded>>

ArchiveLocal ==
    /\ localState = "live"
    /\ localState' = "archived"
    /\ UNCHANGED <<localEpoch, bridgeState, queueHead, wakeSent, wakeEpoch,
                   wakeAttempts, claimed, settled, reconnected, wokeArchived, claimedForeign, stranded>>

RemoteDisconnect ==
    /\ bridgeState = "ready"
    /\ bridgeState' = "reconnecting"
    /\ UNCHANGED <<localState, localEpoch, queueHead, wakeSent, wakeEpoch,
                   wakeAttempts, claimed, settled, reconnected, wokeArchived, claimedForeign, stranded>>

RemoteReconnect ==
    /\ bridgeState = "reconnecting"
    /\ bridgeState' = "ready"
    /\ reconnected' = TRUE
    /\ UNCHANGED <<localState, localEpoch, queueHead, wakeSent, wakeEpoch,
                   wakeAttempts, claimed, settled, wokeArchived, claimedForeign, stranded>>

ReconcileWake ==
    /\ bridgeState = "ready" /\ queueHead = "peer" /\ ~claimed /\ ~settled
    /\ localState = "live"
    /\ (~wakeSent \/ (Revision = "supervised" /\ wakeAttempts < 2))
    /\ wakeSent' = TRUE
    /\ wakeEpoch' = localEpoch
    /\ wakeAttempts' = IF wakeAttempts < 2 THEN wakeAttempts + 1 ELSE 2
    /\ wokeArchived' = (wokeArchived \/ localState = "archived")
    /\ UNCHANGED <<localState, localEpoch, bridgeState, queueHead, claimed, settled,
                   reconnected, claimedForeign, stranded>>

CheckStranded ==
    /\ localState = "live" /\ queueHead = "peer" /\ ~claimed /\ ~settled
    /\ wakeSent /\ wakeEpoch # localEpoch
    /\ stranded' = TRUE
    /\ UNCHANGED <<localState, localEpoch, bridgeState, queueHead, wakeSent, wakeEpoch,
                   wakeAttempts, claimed, settled, reconnected, wokeArchived, claimedForeign>>

ClaimAndSettle ==
    /\ bridgeState = "ready" /\ localState = "live" /\ queueHead = "peer"
    /\ wakeSent /\ wakeEpoch = localEpoch /\ ~claimed /\ ~settled
    /\ claimed' = TRUE /\ settled' = TRUE /\ queueHead' = "none"
    /\ wakeSent' = FALSE /\ wakeEpoch' = 0 /\ wakeAttempts' = 0
    /\ UNCHANGED <<localState, localEpoch, bridgeState, reconnected, wokeArchived, claimedForeign, stranded>>

AttemptForeignClaim ==
    /\ bridgeState = "ready" /\ localState = "live" /\ queueHead = "foreign"
    /\ claimedForeign' = claimedForeign
    /\ UNCHANGED <<localState, localEpoch, bridgeState, queueHead, wakeSent, wakeEpoch,
                   wakeAttempts, claimed, settled, reconnected, wokeArchived, stranded>>

Next ==
    \/ EnqueuePeer \/ EnqueueForeign \/ LocalCrash \/ LocalRestart \/ ArchiveLocal
    \/ RemoteDisconnect \/ RemoteReconnect \/ ReconcileWake \/ CheckStranded
    \/ ClaimAndSettle \/ AttemptForeignClaim

SurvivesProcessRestart == bridgeState # "dead"
NoStrandedAfterWakeCrash == ~stranded
ArchivedNeverWoken == ~wokeArchived
OnlyConsentingPeerClaimed == ~claimedForeign
BoundedWakeState == wakeAttempts <= 2 /\ (settled => (~wakeSent /\ wakeAttempts = 0))

DiagnosticNoWakeCrashRecovery == ~(localEpoch = 2 /\ settled)
DiagnosticNoReconnectRecovery == ~(reconnected /\ settled)
DiagnosticNoArchiveHold == ~(localState = "archived" /\ queueHead = "peer")
DiagnosticNoForeignBlock == ~(queueHead = "foreign" /\ bridgeState = "ready")
=============================================================================
