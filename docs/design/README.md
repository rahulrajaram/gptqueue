# Design references

Design records for features that are planned but not yet implemented. They
describe intended behaviour, alternatives and open questions; the code and the
user-facing docs remain the authority for shipped behaviour.

Status terms: **Decided** means the design direction is settled (implementation
may still need approval); **Proposed** means a draft position; **Deferred**
means intentionally postponed; **Open** means undecided.

| Document | Decided (2026-12-05) | Proposed | Deferred / Open |
|---|---|---|---|
| [PRIORITIES.md](PRIORITIES.md) | P1: waking-first claim order, FIFO within class; cap, admission and wake unchanged; no priority field | claim-script implementation | Deferred: advisory levels, per-class queues. Open: `receive_message` ordering (BLPOP, outside P1) |
| [GROUPS.md](GROUPS.md) | S1 loopback first slice; G1 operator-only membership and allowlists; G2 `@` reserved for groups; R1 allowlists as a local routing rule; R2 per-send authorization snapshot | records, bounds, fan-out model F1, result shape, retry budget, refusal codes | Deferred: shared team inbox, quorum tasks, file import. Open: delegated writes after G1, self-leave |
| [IDENTITY.md](IDENTITY.md) | S1, D2 daemon session tracking and expiry, D3 fail clearly on an unreachable daemon; G1, G2, R1, R2 | tuple authorization model, one credential per name | Deferred (S1): LAN credentials and machine layering. Open: ID-2 sender proof for all waking classes, ID-5 owned-reply registration continuity, allowlist principal |

None of these features is implemented in 0.1.1.
