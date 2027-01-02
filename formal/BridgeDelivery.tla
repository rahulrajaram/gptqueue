------------------------- MODULE BridgeDelivery -------------------------
EXTENDS Naturals
CONSTANT Revision
VARIABLES localState, localEpoch, observedLocal, bridgeState, q1, q2,
          wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
          reconnected, expiredOnce, mismatchSeen, wokeArchived,
          claimedForeign, leakedClaim, stranded
vars == <<localState, localEpoch, observedLocal, bridgeState, q1, q2,
          wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
          reconnected, expiredOnce, mismatchSeen, wokeArchived,
          claimedForeign, leakedClaim, stranded>>

HasPeerTask == q1 = "peer_task" \/ q2 = "peer_task"
FirstWaking == IF q1 \in {"peer_task", "foreign_task"} THEN q1
               ELSE IF q2 \in {"peer_task", "foreign_task"} THEN q2
               ELSE "none"

Init ==
    /\ localState = "live" /\ localEpoch = 1 /\ observedLocal = "none"
    /\ bridgeState = "ready" /\ q1 = "none" /\ q2 = "none"
    /\ wakeSent = FALSE /\ wakeEpoch = 0 /\ wakeAttempts = 0
    /\ claimPhase = "none" /\ ownedClaims = 0
    /\ reconnected = FALSE /\ expiredOnce = FALSE /\ mismatchSeen = FALSE
    /\ wokeArchived = FALSE /\ claimedForeign = FALSE
    /\ leakedClaim = FALSE /\ stranded = FALSE

EnqueuePeerTask ==
    /\ q1 = "none" /\ q2 = "none" /\ claimPhase = "none"
    /\ q1' = "peer_task"
    /\ UNCHANGED <<localState, localEpoch, observedLocal, bridgeState, q2,
                   wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
                   reconnected, expiredOnce, mismatchSeen, wokeArchived,
                   claimedForeign, leakedClaim, stranded>>

EnqueueQuietBeforePeerTask ==
    /\ q1 = "none" /\ q2 = "none" /\ claimPhase = "none"
    /\ q1' = "peer_quiet" /\ q2' = "peer_task"
    /\ UNCHANGED <<localState, localEpoch, observedLocal, bridgeState,
                   wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
                   reconnected, expiredOnce, mismatchSeen, wokeArchived,
                   claimedForeign, leakedClaim, stranded>>

EnqueueQuietBeforeForeignTask ==
    /\ q1 = "none" /\ q2 = "none" /\ claimPhase = "none"
    /\ q1' = "peer_quiet" /\ q2' = "foreign_task"
    /\ UNCHANGED <<localState, localEpoch, observedLocal, bridgeState,
                   wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
                   reconnected, expiredOnce, mismatchSeen, wokeArchived,
                   claimedForeign, leakedClaim, stranded>>

ObserveLocal ==
    /\ localState \in {"live", "wake_unavailable", "archived"}
    /\ observedLocal' = localState
    /\ UNCHANGED <<localState, localEpoch, bridgeState, q1, q2,
                   wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
                   reconnected, expiredOnce, mismatchSeen, wokeArchived,
                   claimedForeign, leakedClaim, stranded>>

LocalCrash ==
    /\ localState = "live"
    /\ localState' = "restarting"
    /\ bridgeState' = IF Revision = "ephemeral" THEN "dead" ELSE bridgeState
    /\ UNCHANGED <<localEpoch, observedLocal, q1, q2,
                   wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
                   reconnected, expiredOnce, mismatchSeen, wokeArchived,
                   claimedForeign, leakedClaim, stranded>>

LocalRestart ==
    /\ localState = "restarting" /\ localEpoch < 2
    /\ localEpoch' = localEpoch + 1
    /\ localState' = "live"
    /\ UNCHANGED <<observedLocal, bridgeState, q1, q2,
                   wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
                   reconnected, expiredOnce, mismatchSeen, wokeArchived,
                   claimedForeign, leakedClaim, stranded>>

ArchiveLocal ==
    /\ localState = "live"
    /\ localState' = "archived"
    /\ UNCHANGED <<localEpoch, observedLocal, bridgeState, q1, q2,
                   wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
                   reconnected, expiredOnce, mismatchSeen, wokeArchived,
                   claimedForeign, leakedClaim, stranded>>

RemoteDisconnect ==
    /\ bridgeState = "ready"
    /\ bridgeState' = "reconnecting"
    /\ IF claimPhase \in {"claimed", "replied"}
       THEN /\ claimPhase' = "none"
            /\ q1' = "peer_task"
            /\ IF Revision = "supervised"
               THEN ownedClaims' = 0 /\ leakedClaim' = leakedClaim
               ELSE ownedClaims' = ownedClaims /\ leakedClaim' = TRUE
       ELSE UNCHANGED <<claimPhase, q1, ownedClaims, leakedClaim>>
    /\ UNCHANGED <<localState, localEpoch, observedLocal, q2,
                   wakeSent, wakeEpoch, wakeAttempts, reconnected, expiredOnce,
                   mismatchSeen, wokeArchived, claimedForeign, stranded>>

RemoteReconnect ==
    /\ bridgeState = "reconnecting"
    /\ bridgeState' = "ready"
    /\ reconnected' = TRUE
    /\ UNCHANGED <<localState, localEpoch, observedLocal, q1, q2,
                   wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
                   expiredOnce, mismatchSeen, wokeArchived, claimedForeign,
                   leakedClaim, stranded>>

RemoteIdentityMismatch ==
    /\ bridgeState \in {"ready", "reconnecting"}
    /\ mismatchSeen' = TRUE
    /\ bridgeState' = IF Revision = "supervised" THEN "halted" ELSE "reconnecting"
    /\ UNCHANGED <<localState, localEpoch, observedLocal, q1, q2,
                   wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
                   reconnected, expiredOnce, wokeArchived, claimedForeign,
                   leakedClaim, stranded>>

SendWake ==
    /\ bridgeState = "ready" /\ FirstWaking = "peer_task" /\ claimPhase = "none"
    /\ observedLocal = "live"
    /\ (~wakeSent \/ (Revision = "supervised" /\ (wakeEpoch # localEpoch \/ wakeAttempts < 2)))
    \* In supervised mode, atomic adm_route rejects sends if local archived after ObserveLocal.
    /\ LET accepted == (Revision = "ephemeral") \/ (localState = "live")
       IN /\ wakeSent' = IF accepted THEN TRUE ELSE wakeSent
          /\ wakeEpoch' = IF accepted THEN localEpoch ELSE wakeEpoch
          /\ wakeAttempts' = IF accepted
                             THEN (IF wakeEpoch # localEpoch THEN 1 ELSE IF wakeAttempts < 2 THEN wakeAttempts + 1 ELSE 2)
                             ELSE wakeAttempts
          /\ wokeArchived' = (wokeArchived \/ (accepted /\ localState = "archived"))
    /\ UNCHANGED <<localState, localEpoch, observedLocal, bridgeState, q1, q2,
                   claimPhase, ownedClaims, reconnected, expiredOnce,
                   mismatchSeen, claimedForeign, leakedClaim, stranded>>

CheckStranded ==
    /\ Revision = "ephemeral"
    /\ localState = "live" /\ HasPeerTask /\ claimPhase = "none"
    /\ wakeSent /\ wakeEpoch # localEpoch
    /\ stranded' = TRUE
    /\ UNCHANGED <<localState, localEpoch, observedLocal, bridgeState, q1, q2,
                   wakeSent, wakeEpoch, wakeAttempts, claimPhase, ownedClaims,
                   reconnected, expiredOnce, mismatchSeen, wokeArchived,
                   claimedForeign, leakedClaim>>

Claim ==
    /\ bridgeState = "ready" /\ localState = "live" /\ claimPhase = "none"
    /\ FirstWaking # "none"
    \* Ephemeral checks raw index 0 (q1), so peer_quiet at q1 passes peek while waking-first pops q2 (foreign_task)!
    \* Supervised checks FirstWaking (and remote --allowed-peers), so foreign_task is refused before pop.
    /\ LET peekAllows == IF Revision = "ephemeral"
                         THEN q1 \in {"peer_task", "peer_quiet"}
                         ELSE FirstWaking = "peer_task"
       IN /\ peekAllows
          /\ IF FirstWaking = "foreign_task"
             THEN /\ claimedForeign' = TRUE
                  /\ UNCHANGED <<q1, q2, claimPhase, ownedClaims>>
             ELSE /\ claimedForeign' = claimedForeign
                  /\ claimPhase' = "claimed"
                  /\ ownedClaims' = IF ownedClaims < 2 THEN ownedClaims + 1 ELSE 2
                  /\ q1' = IF q1 = "peer_task" THEN "none" ELSE q1
                  /\ q2' = IF q2 = "peer_task" THEN "none" ELSE q2
    /\ UNCHANGED <<localState, localEpoch, observedLocal, bridgeState,
                   wakeSent, wakeEpoch, wakeAttempts, reconnected, expiredOnce,
                   mismatchSeen, wokeArchived, leakedClaim, stranded>>

Reply ==
    /\ bridgeState = "ready" /\ localState = "live" /\ claimPhase = "claimed"
    /\ claimPhase' = "replied"
    /\ UNCHANGED <<localState, localEpoch, observedLocal, bridgeState, q1, q2,
                   wakeSent, wakeEpoch, wakeAttempts, ownedClaims, reconnected,
                   expiredOnce, mismatchSeen, wokeArchived, claimedForeign,
                   leakedClaim, stranded>>

Ack ==
    /\ bridgeState = "ready" /\ localState = "live" /\ claimPhase = "replied"
    /\ claimPhase' = "settled"
    /\ ownedClaims' = IF ownedClaims > 0 THEN ownedClaims - 1 ELSE 0
    /\ wakeSent' = FALSE /\ wakeEpoch' = 0 /\ wakeAttempts' = 0
    /\ UNCHANGED <<localState, localEpoch, observedLocal, bridgeState, q1, q2,
                   reconnected, expiredOnce, mismatchSeen, wokeArchived,
                   claimedForeign, leakedClaim, stranded>>

LeaseExpire ==
    /\ claimPhase \in {"claimed", "replied"}
    /\ claimPhase' = "none"
    /\ q1' = "peer_task"
    /\ expiredOnce' = TRUE
    /\ IF Revision = "supervised"
       THEN ownedClaims' = 0 /\ leakedClaim' = leakedClaim
       ELSE ownedClaims' = ownedClaims /\ leakedClaim' = TRUE
    /\ UNCHANGED <<localState, localEpoch, observedLocal, bridgeState, q2,
                   wakeSent, wakeEpoch, wakeAttempts, reconnected,
                   mismatchSeen, wokeArchived, claimedForeign, stranded>>

Next ==
    \/ EnqueuePeerTask \/ EnqueueQuietBeforePeerTask \/ EnqueueQuietBeforeForeignTask
    \/ ObserveLocal \/ LocalCrash \/ LocalRestart \/ ArchiveLocal
    \/ RemoteDisconnect \/ RemoteReconnect \/ RemoteIdentityMismatch
    \/ SendWake \/ CheckStranded \/ Claim \/ Reply \/ Ack \/ LeaseExpire

SurvivesProcessRestart == bridgeState # "dead"
NoStrandedAfterWakeCrash == ~stranded
ArchivedNeverWoken == ~wokeArchived
OnlyConsentingPeerClaimed == ~claimedForeign
NoOwnedClaimLeak == ~leakedClaim
IdentityMismatchFailsClosed == mismatchSeen => bridgeState = "halted"

DiagnosticNoWakeCrashRecovery == ~(localEpoch = 2 /\ claimPhase = "settled")
DiagnosticNoQuietBeforeTaskDrain == ~(q1 = "peer_quiet" /\ claimPhase = "settled")
DiagnosticNoReconnectRecovery == ~(reconnected /\ claimPhase = "settled")
DiagnosticNoLeaseExpireRecovery == ~(expiredOnce /\ claimPhase = "settled")
DiagnosticNoArchiveHold == ~(localState = "archived" /\ HasPeerTask)
=============================================================================
