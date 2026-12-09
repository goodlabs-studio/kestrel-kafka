---
description: Find verified Kafka resilience test examples, supported failure modes and the scope of KESTREL backend and catalogue coverage.
---

# What can I test with KESTREL?

KESTREL lets you check how a Kafka client or application behaves when the Kafka cluster misbehaves in a controlled, repeatable way: a request fails with a given error, a connection is dropped at a chosen moment, a coordinator moves, a response is held back. Your application runs unmodified against a controlled Kafka backend, KESTREL injects the failure, and recorded evidence plus your own assertions decide whether the application recovered.

This page is organised by what a Kafka developer wants to verify. It is a **nonexhaustive guide to what is demonstrated today**, not a feature list and not a promise that Kafka protocol behaviour in general is supported. Support is stated by the backend and checked by contract tests, and anything not advertised is unsupported ([capabilities](concepts/capabilities.md)).

## How to read the status labels

| Label | Meaning | How it is established |
| --- | --- | --- |
| **Verified, with example** | A runnable, CI-executed example exists in this guide. | The example is a named region of a test CI runs (see the linked recipe). |
| **Implemented, no developer-facing example yet** | The backend advertises the capability and a contract test proves it, but this guide has no example for it. | A capability id in [`capability.go`](../../kestrel-backends/kfake/adapter/capability/capability.go) (`Advertised()`) and the contract tests named in the [ADR index](../adr/README.md). |
| **Experimental or conditional** | Available, but through an experimental API, or only on certain backends or targets. | The status of the ADR that accepts it. |
| **Unsupported or not claimed** | Not advertised, or no contract exists. A scenario that needs it fails explicitly. | Absence from `Advertised()`, or an ADR that lists it as not built. |

Only `Passed` is a pass. Unsupported, invalid or inconclusive results are never equivalent to success ([outcomes](concepts/outcomes.md)).

## Reusable scenario library

The built-in [catalogue](using/catalogue.md) exposes versioned experiments across producer recovery, transactions, consumer groups, offsets, protocol and metadata operations, connection lifecycle and authorization. Browse the [generated catalogue](../generated/inventory/catalogue.md) for the actual default definitions, rather than treating this page as an exhaustive list. These are parameterized where documented; backend capabilities and workload obligations determine applicability. To author another definition without changing KESTREL, see [portable scenarios](recipes/portable-scenarios.md). A reusable catalogue definition does not establish full fault fidelity on every backend or every Kafka release. The [scenario catalogue coverage](#scenario-catalogue-coverage) section below says how the catalogue relates to the verified coverage on this page.

## Producer errors and retries

What you can verify: that a producer recovers from a retriable broker error, and that a producer configured not to retry is reported as not recovering, with the failed send identified.

| Need | Status |
| --- | --- |
| Return a Kafka error code (the examples use NOT_LEADER_OR_FOLLOWER) for the nth Produce to a topic partition, before the broker applies it | **Verified, with example**: [producer recovers from a retriable error](recipes/producer-recovers.md) and [detecting a producer that does not recover](recipes/producer-does-not-recover.md). Requires the fault arming and observation capabilities. |
| Lose the acknowledgment of a Produce the broker did apply, so a retrying producer must cope with a possible duplicate (disconnect or reset after apply) | **With example:** [lost acknowledgement](recipes/lost-acknowledgement.md) (disconnect; reset is separately advertised). its fidelity-catalogue row `produce.lost-ack-retry` has two variants: `withhold-before-send` (the response is withheld before it is written, by the interposer of the [real Kafka backend](real-kafka-backend.md)) is `Reproduced` against Apache Kafka 3.9.0 with `kafka-clients` 3.9.0, and `disconnect-after-apply` (the variant this row's capability names) is `Unverified`, because the interposer has no after-apply phase. |
| Close the connection before the broker applies a Produce | **With example:** [portable scenario](recipes/portable-scenarios.md). Fidelity row `produce.before-apply-disconnect`, `Reproduced` against Apache Kafka 3.9.0 with `kafka-clients` 3.9.0 through the interposer of the [real Kafka backend](real-kafka-backend.md); no other release or client is claimed. |
| Produce acknowledgment level (`acks`) and compression visible in the evidence | **Implemented, no developer-facing example yet.** Declared as observation fields in `capability.go`. |

## Request and response failures and connection disruption

What you can verify: that a client reconnects, retries and times out sensibly when requests are held, stalled or connections are refused or reset.

| Need | Status |
| --- | --- |
| Refuse new connections for a bounded time, then accept | **Implemented, no developer-facing example yet.** Catalogue row `connection.refuse`, `Unverified` against real Kafka. |
| Stall, black-hole, fragment or throttle the bytes of a connection; reset instead of an orderly close | **Implemented, no developer-facing example yet.** Declared in `capability.go`; the kfake transport is documented as experimental until a second Kafka client passes the same contracts ([ADR-0013](../adr/0013-kfake-transport-view.md)). |
| Hold a request or its response until the test releases it | **With example:** [holds](recipes/holds.md). Held APIs are listed in `capability.go`; contract `HoldContract` ([ADR-0011](../adr/0011-kfake-backend.md)). |
| Alter the answer to a request at the before-send phase with a typed response patch (for example a rewritten broker list, a garbage or truncated body, a wrong correlation id) | **Implemented, no developer-facing example yet.** `PatchOps` in `capability.go`; see [ADR-0015](../adr/0015-fault-model.md). |
| Return an error answer at the before-send phase | **Unsupported** on the packaged kfake backend, and used as the worked example of an unsupported scenario: [unsupported capabilities](recipes/unsupported-capabilities.md). |

## Consumer and group coordination

What you can verify: how a consumer or group member reacts when a group coordinator or a partition leader moves, a broker leaves or becomes unavailable, or metadata changes.

| Need | Status |
| --- | --- |
| Move a partition leader, move one group's or one transactional id's coordinator, make a broker unavailable or restore it, add or remove a broker, lower an advertised API version | **Implemented, no developer-facing example yet.** Cluster mutation capabilities in `capability.go`; contracts `BrokerLifecycleContract` and `ClientRecoveryTest` ([ADR-0011](../adr/0011-kfake-backend.md)). |
| Observe group membership and protocol evidence | **With example:** [group recovery](recipes/group-recovery.md). State witnesses and request fields (group member, coordinator keys, group state) in `capability.go`. |
| A rebalance triggered and judged end to end | **With example:** [group rebalance](recipes/group-recovery.md), including a negative control. Simulator contract only; no general real-Kafka fidelity claim. |

## Offsets and metadata

What you can verify: that an application handles a failed offset commit, and that committed offsets or partition end offsets are what you expect.

| Need | Status |
| --- | --- |
| Return a typed error to an OffsetCommit for a given consumer group before it is applied | **Implemented, no developer-facing example yet.** `OffsetCommitFaultContract` ([ADR-0011](../adr/0011-kfake-backend.md), [ADR-0015](../adr/0015-fault-model.md)). |
| Read committed offsets and partition offsets as evidence | **With examples:** [transaction witnesses](recipes/transaction-witness.md), [lost acknowledgement](recipes/lost-acknowledgement.md), and [catalogue](using/catalogue.md). State-witness capabilities in `capability.go` ([ADR-0012](../adr/0012-scenario-runner.md), witness step). |
| Metadata and API-version behaviour | **Implemented, no developer-facing example yet.** Advertised-version ceiling and advertised-host mutations in `capability.go`. |

## Idempotent and transactional operations

What you can verify: that an application using a transactional producer, or an idempotent one, behaves correctly when a commit or an acknowledgment is lost.

| Need | Status |
| --- | --- |
| Committed transactional records are visible to a `read_committed` consumer and aborted ones are not | **Reproduced against real Apache Kafka as a baseline** (catalogue row `txn.commit-abort-visibility`: one partition, one producer, three transactions; no coordinator failure or fencing). See the [exact-log catalogue entry](using/catalogue.md); the [transaction witness recipe](recipes/transaction-witness.md) illustrates the weaker offset-only claim. |
| Lose the acknowledgment of an EndTxn that was applied (an ambiguous commit or abort) | **Implemented, no developer-facing example yet.** Declared in `capability.go`. |
| Fencing, coordinator failure during a transaction | **Conditional.** The [generated scenario catalogue](../generated/inventory/catalogue.md) lists simulated scenarios for these behaviors. The real-Kafka visibility baseline excludes both; no general real-Kafka fidelity claim follows. |

## Fault application, observation and recovery verification

What you can verify: that the fault you injected was really applied, that the client sent the requests you expected afterwards, and that the application's final outcome is correct.

| Need | Status |
| --- | --- |
| Assert the fault was applied once, caused by its match, and a Produce followed | **Verified, with example**: [verify the fault was applied](recipes/verify-fault-applied.md). |
| Application assertion on the final outcome (every record acknowledged) | **Verified, with example**: [producer recovers](recipes/producer-recovers.md). |
| The same checks driven over the remote API (request observed, fault applied, recovery assertions) | **Experimental**: [a complete remote-control scenario](recipes/remote-scenario.md). The experimental `kestrel.remote.v1` host is distributed in the release or development pin ([ADR-0017](../adr/0017-remote-control-api.md)). |

## Unsupported capabilities and scenarios that cannot execute

What you can verify: that a scenario the backend cannot honour does not pass, names what is missing, and can only be skipped explicitly.

| Need | Status |
| --- | --- |
| A scenario needing a capability the backend lacks is `Unsupported` | **Verified, with example**: [unsupported capabilities](recipes/unsupported-capabilities.md). |
| Skipping such a scenario as an explicit abort, never a pass | **Verified, with example**, same recipe. |

## Scenario catalogue coverage

The sections above describe **verified execution coverage**: behavior with a runnable example, a contract test or a recorded comparison. This section is separate. It describes the broader areas that the scenario catalogue represents, and it is **not** a claim of verified coverage.

The source catalogue represents these areas:

- producer behavior, idempotence and recovery;
- consumer behavior, offsets and group coordination;
- transactions, recovery and visibility;
- metadata and coordinator discovery;
- fetch behavior and continuity;
- broker availability and topology changes;
- topic lifecycle and administration;
- protocol errors and identity;
- normal behavioral baselines as well as failure scenarios.

The catalogue contains definitions with different levels of execution support and qualification. A definition that is listed, or that passes structural admission, has not thereby been run, qualified or compared with real Kafka, and it is not promoted into the verified coverage above without execution evidence. Equally, the qualified behavior above stays qualified when the broader catalogue is incomplete.

| To find out | Look at |
| --- | --- |
| Which definitions are available, and what each requires | The [generated scenario catalogue](../generated/inventory/catalogue.md) |
| What a backend advertises | The [generated capability matrix](../generated/inventory/capabilities.md) |
| Which workload operations an executor can perform | The [managed actors guide](using/managed-actors.md) |
| What was compared with real Apache Kafka | The [fidelity catalogue](../conformance/fidelity-catalogue.tsv) |

## Where the complete picture is

- **What a backend advertises:** [`capability.go`](../../kestrel-backends/kfake/adapter/capability/capability.go), whose `Advertised()` returns every capability the kfake backend honours. This guide deliberately does not copy it.
- **What was compared with real Apache Kafka:** the [fidelity catalogue](../conformance/fidelity-catalogue.tsv). It is small and its rows state their own limits. At present four rows are `Reproduced`, all on Apache Kafka 3.9.0 with `kafka-clients` 3.9.0: two baselines (acknowledged produce, transaction visibility) and two fault scenarios (`produce.lost-ack-retry` in `withhold-before-send`, `produce.before-apply-disconnect`). Every other fault row and variant is `Unverified` against real Kafka ([ADR-0009](../adr/0009-conformance-contract.md)). The real Kafka backend advertises its own, narrower capability set ([guide](real-kafka-backend.md)).
- **How far each decision is implemented:** the [ADR index](../adr/README.md).
- **Signatures:** the [Java reference](../reference/java-api.md) and the [remote schema reference](../generated/proto/remote-v1/remote-v1.md).

## Next

- [Quickstart: Java and JUnit](getting-started/java.md)
- [Quickstart: remote control](getting-started/remote.md)
- [Testing recipes](recipes/index.md)
- [Core concepts](concepts/index.md)

For a generated comparison of static advertisements, see the [capability matrix](../generated/inventory/capabilities.md).
