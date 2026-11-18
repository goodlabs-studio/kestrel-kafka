# Stage-0 issue drafts (#54)

**Status:** drafts for review. **S1-S5 were filed as #130-#134 after review; S6 is handled directly as a documentation fix (no issue).** Existing issues #54 and #56-#63, #68, #119-#122 and #125 remain the implementation trackers and are not duplicated. Each draft is design or documentation work: none authorises implementation.

| # | Proposed title | Kind | Depends on | Notes |
|---|---|---|---|---|
| S1 (#130) | Remote operation admission: choose and adversarially test the retry-safety mechanism (E15-M) | design + BDD contract | ADR-0016 | Candidate mechanisms: sequenced command stream with epoch and fencing; server-issued admission windows; other bounded strategy. Prerequisite: ADR-0016 only for *adopting* a mechanism, not for investigating it. Must test concurrent clients sharing a principal, out-of-order arrival, eviction and watermark invariants under quotas, reconnect and epochs, and the lost-close-acknowledgment case. Output: an executable contract and a recommendation for the remote-control ADR. **Does not** accept any mechanism |
| S2 (#131) | Remote-control ADR: compare transport, hosting and authorisation (E1, E2, E14) | ADR draft | ADR-0016, S1 | Score gRPC, HTTP/JSON with streaming and any combination against the binding constraints (stable identities, concurrent consumers, asynchronous execution, replay from a position, reconciliation); compare bearer attachment credentials with authenticated principals holding grants; host distribution and version coupling. Leaves the choice to the review |
| S3 (#132) | Java and SPI compatibility register and migration plan for the consumer API | documentation + design | `docs/design/api-validation.md` 4.1 | Compatibility *verification and migration decisions* (the register exists in `api-validation.md` 4.1): per type, source and binary classification, the ADR-0008 pre-1.0 and post-1.0 policy, the migration option (default methods, successor types, a separately named result-returning operation). Includes `ClusterMutationPort.execute`, `ResetCluster`, `ArmedRule`, sealed hierarchies, `BootstrapEndpoints` |
| S4 (#133) | Draft ADR-0012 and ADR-0006 amendments for witnesses and workload evidence | ADR drafts | ADR-0015 (provisional), ADR-0016 | Witness step and evidence record with consistency guarantees; remote workload coordination; hold events. **Preserve the current close-before-drain sequencing until the amendment is accepted** |
| S5 (#134) | Backend-wire typed error taxonomy | **design only initially**; implementation is Stage 1 | none | `ControlError` kinds for not-found, already-exists, invalid-argument and resource-exhausted so the Java adapter stops collapsing them to `TransportFailure`; maps to typed `BackendError`. Includes the duplicate-rule-id case |
| S6 (direct fix) | ADR documentation drift: D3-D6 of the API audit | documentation | none | ADR-0010 open question already implemented; per-demand relay superseded by credit; `BROKER_REMOVED` in ADR-0006/0013; `ResponseDelivered` in ADR-0003; proto comments on `replay_cursor` and session scope |
| (existing) | ADR-0015 acceptance | explicit decision | review | #119 remains open; accepting ADR-0016 does not accept it, and vice versa |

Suggested sequencing: S6 and S5 are independent and early; S3 precedes stage 1; S1 and S2 precede stage 4a; S4 precedes the witness slice (#62).

## Agent work packages

The issues above are **traceability records**; they are not one agent assignment each, and no further small issues should be filed unless they are independently actionable defects or decisions. Work is organised as three agent work packages, each producing a limited number of coherent, reviewable changes. The existing issues are retained, not merged or closed administratively.

| Package | Issues | Goal |
|---|---|---|
| Remote-control architecture | #130, #131 | Settle admission, authorisation, hosting and transport semantics together |
| Java and protocol contracts | #132, #134 | Resolve public compatibility and preserve typed failures through the backend wire |
| Scenario and evidence semantics | #133, #119 and related ADRs | Align the fault model, observation guarantees and scenario execution |

After the architectural baseline (#128 merged, ADR-0016 decided as Proposed or Accepted, the genuinely blocking choices above settled), work moves to BDD-driven delivery of complete behavioural capabilities, one coherent PR each. Human review concentrates on changes to accepted contracts, unexpected compatibility consequences, unresolvable design alternatives and failed acceptance criteria.
