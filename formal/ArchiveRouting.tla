------------------------- MODULE ArchiveRouting -------------------------
EXTENDS Naturals
CONSTANT Revision
VARIABLES state, epoch, observed, queued, receipt, rejected, unsafe, lost
vars == <<state, epoch, observed, queued, receipt, rejected, unsafe, lost>>
Init ==
    /\ state = "live" /\ epoch = 1 /\ observed = 0
    /\ queued = 0 /\ receipt = FALSE /\ rejected = FALSE /\ unsafe = FALSE /\ lost = FALSE
Observe ==
    /\ state = "live" /\ observed' = epoch
    /\ UNCHANGED <<state, epoch, queued, receipt, rejected, unsafe, lost>>
Archive ==
    /\ state = "live" /\ state' = "archived"
    /\ UNCHANGED <<epoch, observed, queued, receipt, rejected, unsafe, lost>>
Disconnect ==
    /\ state = "live" /\ state' = "offline"
    /\ UNCHANGED <<epoch, observed, queued, receipt, rejected, unsafe, lost>>
OwnerRestore ==
    /\ state # "live" /\ epoch < 3 /\ epoch' = epoch + 1 /\ state' = "live"
    /\ UNCHANGED <<observed, queued, receipt, rejected, unsafe, lost>>
Send ==
    /\ observed # 0
    /\ LET valid == state = "live" /\ epoch = observed
           accept == ~receipt /\ (valid \/ Revision = "presence")
       IN /\ queued' = IF accept THEN queued + 1 ELSE queued
          /\ receipt' = (receipt \/ accept)
          /\ rejected' = (~receipt /\ ~accept)
          /\ unsafe' = (unsafe \/ (accept /\ ~valid))
          /\ lost' = (lost \/ (receipt /\ ~receipt'))
    /\ UNCHANGED <<state, epoch, observed>>
Next == Observe \/ Archive \/ Disconnect \/ OwnerRestore \/ Send
ExactCurrentOwner == ~unsafe
NoDuplicate == queued <= 1
NoRejectionResidue == rejected => (~receipt /\ queued = 0)
ReceiptPreserved == ~lost /\ (receipt <=> queued = 1)
DiagnosticNoRebind == ~(epoch = 2 /\ observed = 2 /\ receipt)
DiagnosticNoStaleRefusal == ~(epoch = 2 /\ observed = 1 /\ rejected)
=============================================================================
