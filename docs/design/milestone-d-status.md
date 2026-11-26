# Milestone D status

Written 2026-11-22 at the end of the last round of Milestone D, from the traceability matrix ([`milestone-d-traceability.md`](milestone-d-traceability.md), the authority for every row) and the reconciliation plan ([`milestone-d-reconciliation.md`](milestone-d-reconciliation.md)). This page states, without softening, what is proven, what is partly proven, what is refused, what waits for something outside the code, and what needs a human decision. It claims nothing the matrix does not.

> **Superseded on 2026-11-23 for the decision status.** ADR-0017 accepted the whole remote surface (Experimental, pre-1.0), so every "Proposed" below that describes a remote message, and the statement that ADR-0017 stays Proposed, is historical: the ADR and the ADR index are authoritative. What is Verified, what is not built and the owner decisions below stand as written.

## What the words mean here

- **Verified** means a test that fails if the behaviour is missing passed in the build of this repository: a contract against the real Go sidecar with an unmodified Kafka client, a Java engine test, or a Go test against franz-go. The build runs on Windows locally and on `linux-amd64` in CI; nothing was run against another operating system or against real Kafka.
- **Proposed** is a different axis. Every remote message of this milestone (witnesses, faults, holds, connection rules, security options, scenario runs, composition, evidence, groups, topology, transactions, recovery) is **implemented and verified in both the Java and the Go suites, and still not accepted**: ADR-0017 records each design under "Decisions for review", and the owner has reviewed only the C2b hold surface. A row can be Verified and its wire form Proposed.
- Nothing here is a release claim. The host is not a published artifact, and no accepted text calls the result a coherent whole API.

## Verified

The backend and the Java engine, verified against the real sidecar and unmodified clients:

- **Topology**: coordinator rehash (D1-07), the topology witness (D1-11), concurrent mutation ordering (D1-13); add and remove broker, leader move, topic create and delete (earlier).
- **Transport**: refuse at accept (D2-01), reset versus close (D2-03), stop reading, stalls and blackhole at byte boundaries (D2-04, D2-06, D2-07, D2-08), bounded latency and timed release (D2-09, D2-10); holds on Produce, OffsetCommit and EndTxn.
- **Producers and transactions**: `UNKNOWN_PRODUCER_ID` (D3-05), epoch fencing by two producers (D3-06), transaction visibility (D3-13), recovery after an ambiguous commit (D3-14).
- **Groups, fetch, protocol**: eager and cooperative rebalance (D4-09, D4-10), group lifecycle (D4-16), fetch min bytes and max wait (D5b-11), log-start advance (D5b-08), leader epoch (D5b-12), TLS, SASL and ACLs (D6-07, D6-09, D6-10, D6-11).
- **Oracles and evidence**: counts, recovery, negative over a complete interval, state invariants, group recovery, transaction visibility, the run report (D7-10 to D7-13, D7-15, D7-16, D7-18; named the evidence export until #205).
- **Scenario engine and remote runs** (Proposed on the wire): parallel, conditional, repeated steps, barriers, fragments, parameters, variants, provenance, mutation steps, per-step results (D8-05 to D8-09, D8-11 to D8-16, D8-19); run creation, lifecycle, cancel, events, outcome, idempotent submission, typed errors (D9-01 to D9-03, D9-05 to D9-11, D9-14, D9-19). Corrected on 2026-11-23 (#205, still Proposed, breaking the earlier wire): the definition carries no backend and a run states its `ExecutionTarget` (D9-01, D9-03, D8-19), run creation is reconciled through `Operations.Get` (D9-11), the recovery credential reads the terminal close or finish operation, verdict and diagnostic assertions are separate fields (D9-08) and the evidence export is the run report; rows C124 to C137.
- **Remote projection added in the last round** (Proposed): connection rules (`ArmConnectionRule` and its family, rows C115 to C119), security options with write-only secrets (rows C120 to C123, including the secret-never-appears evidence of D6-12), against the real sidecar with franz-go.
- **One same-assertion cross-client run**: a single scenario definition run by franz-go and by a Java producer with the same outcome and digest (`cross-client.textproto`). One behaviour, not the matrix.

## Partial, and why

Every row below has a stated limit in the matrix. By cause:

- **kfake gives no way to inject it, or to see it**: out-of-sequence producers (D3-02 to D3-04), epoch transitions (D3-08, D3-09 to D3-11), stale-generation and instance fencing (D4-02 to D4-04, D4-08, D4-14, D4-15), after-apply typed answers and other error codes (D5a-01, D5a-02, D5a-09, D5a-10, D4-12), partial failures (D5b-02, D5b-05, D5b-09, D5b-13).
- **The log witness is refused** because kfake exposes no record contents: the no-loss and no-duplicate oracles read a log witness this backend cannot give (D7-14, D7-05 has no topology oracle either).
- **Unsupported version behaviour is the backend's, not ours** (D6-03): kfake closes the connection where the protocol asks for UNSUPPORTED_VERSION; a fault rule applies at an older version (D6-02, Verified for Produce only). Mutual TLS, cipher and protocol-version refusals are not provided (D6-08).
- **Evidence is the client's behaviour, not an event**: a stall records nothing when it acts, so its only evidence is what a client sees; the remote wait on a connection rule is therefore refused for anything but a refusal.
- **Two clients only** (D6-06, D10a-01 to D10a-05): Java and franz-go, parallel evidence except the one shared scenario above. No other client library is in the build.
- **The host's own limits** (D9-04, D9-12, D9-13, D9-16, D9-17, D9-18, D8-01 to D8-04, D8-12): a run is the principal's resource and lives and dies with the host process; no recorded outcome survives a host; typed parameters beyond text slots are not built.
- **Other**: D1-08 (live-client topic recreate under traffic is not exercised), D7-08 (cursor and gap signals on the remote stream, partly), D10b-07 to D10b-09 (robustness and stress, partly).

## Unsupported (decided refusals, tested, never a pass)

The infeasible rows on the pinned kfake, each refused naming the exact capability ids: restart keeping identity (D1-03), targeted group and transaction coordinator moves (D1-05, D1-06), partition expansion (D1-09), a coordinator move inside a transaction (D3-15), and D5a-06, D5a-08, D5a-11, D5b-01, D5b-07. They do not count as complete.

## Blocked

- **D10a-06, D10a-07**: the real-Kafka comparison and its report. Needs a real Kafka as a second broker (#26), and the pinned `real-kafka-conformance` gate stays pending and waivable by a pre-release only.

## Deferred

- **D9-21** durable run recovery (Milestone E).
- Remote topology as a rule action, shared mode, TLS on the host's own listener, publication of the host, the Python suite.

## Assessed and left, on purpose

- **Stale metadata views (D1-12, D5a-07)**: a hold on Metadata needs a contract of a new kind (the hold contract proves holds by the witness of their effect, and Metadata has none; what "stale" means is client behaviour). That is a design to review, recorded in the matrix, not a slice to rush.
- **Flexible headers and protocol families across clients (D6-04, D6-05)**: not driven.

## Decisions of the owner (2026-11-22)

These were the decisions waiting for the owner; the owner decided them on 2026-11-22 (ADR-0017, "Owner decisions of 2026-11-22"). **None accepts a contract.**

1. **Run expiry (D9-17): never-evict is retained** for the current child host. The run cap and the explicit `RESOURCE_EXHAUSTED` stay. Expiry is deferred until long-lived or shared hosting has a coherent result-retention and idempotency contract.
2. **Connection-rule wire design: the separate ledger is retained provisionally.** `DisarmAllFaults` covers request rules only and does not clean up connection rules (they stay armed until `DisarmConnectionRule` or the end of the session); the proto comments, ADR-0017 and this page say so, and row C116 proves it.
3. **Session security: write-only credentials and per-host keyed HMAC fingerprints are the proposed design.** The redaction acceptance tests (rows C121, C123) are preserved.
4. **ADR-0017 stays Proposed** until the accumulated API is reviewed coherently; merging implementations does not accept contracts. The API-design policy asks for the review of the whole before any of it is called a stable API.
5. **TLS on the host's own listener is deferred** while the host is loopback-only and unpublished. An authenticated, encrypted transport is required before a non-loopback, shared or published host is permitted.

## How this was checked

`./gradlew build` (the Go vet and race tests, the contract suite against the real sidecar, the architecture rules, the Java and Go suites of the shared catalogue, now 137 rows) passed on every branch of the last round before it was pushed. CI results of each pull request are reported on the pull request; a failure found there (a Linux timing of the connection-refusal test) was fixed and is recorded in its commit.
