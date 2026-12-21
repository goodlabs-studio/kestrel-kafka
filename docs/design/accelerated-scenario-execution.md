# Accelerated scenario execution

**Status:** Design direction; concrete mechanisms and public contracts are not accepted or implemented by this document. The speed objective is established by the [product vision](../policy/PROJECT_VISION.md) and [project principles](../policy/PROJECT_PRINCIPLES.md). Follow [#296](https://github.com/goodlabs-studio/kestrel-kafka/issues/296) for accelerated execution and [#494](https://github.com/goodlabs-studio/kestrel-kafka/issues/494) for observation completion semantics. Track implementation work in issues, not here.

## Problem and success criterion

Real Kafka integration suites pay not just for provisioning but also for retries, backoffs, consumer rebalances, expiry, deliberate fault durations and observation windows. This cost limits the number and combinations of failure cases a team runs. KESTREL should make broad, meaningful coverage of the actual system under test practical during routine development and CI.

Distinguish framework verification, simulator fidelity and downstream SUT verification as in the [development method](../policy/DEVELOPMENT_METHOD.md#performance-and-verification-obligations). Speeding up a build or a mock is not evidence of faster tests of a real SUT. KESTREL invests in generic fidelity qualification so independent consumers can reuse the simulation; it does not assume responsibility for their product-specific assertions, integration risks or unsupported behaviors.

## Candidate execution approaches

These are possible paths to the objective, not a commitment to four new API modes. Choose mechanisms using measurements and behavioral feasibility.

| Approach | Intended use and limits |
| --- | --- |
| Real Kafka, real time, native client | Reference for Kafka-visible behavior and integration that depends on the real broker, deployment or physical time. |
| Simulation, real time, unmodified client/SUT | First-class black-box native Kafka workflow; today the production simulator uses real TCP and time. Optimize orchestration, isolation, host reuse, and waits that can complete on evidence. |
| Simulation with accelerated configuration | Use coherent, explicit client and broker settings for incidental timing (e.g. heartbeat, reconnect, retry and Fetch waiting) while preserving the behavior and relationships the scenario requires. Qualify the actual settings. |
| Controlled-time simulation | Execute actual client/broker behavior against coordinated logical time where a feasibility study and equivalence evidence justify it. May include optional time-aware native clients and cooperating SUT participants; not a requirement for black-box execution. |

These approaches are independent of the existing managed, consumer-bound or external workload ownership model. The same definition, workload and assertions should be reusable wherever the requirements can be met; a different behavioral obligation needs an explicit variant or derived definition. Selection, admission, effective configuration and provenance must be designed coherently across Java and remote APIs, not as a second engine.

## Preserve the obligations

Classify waits before changing them:

- **Eventual satisfaction:** finish promptly on the required event or positive result.
- **Bounded state:** finish on justified, causally complete evidence for the scope; a current end offset or instantaneous witness does not rule out subsequent retries, held requests or transaction effects.
- **Sustained temporal observation:** evaluate the entire required interval, or fail promptly on a violation; never equate quietness with success.

See [observation completion](observation-window-semantics.md) and [efficient scenario execution](../development/test-determinism.md#9a-efficient-scenario-execution). First remove unnecessary waits and qualify incidental configuration changes. A deadline for delivering a record, expiring a transaction or detecting a lost member may itself be the stimulus. Preserve semantic durations and relative constraints; accelerate logical rather than semantic time. Keep real infrastructure watchdogs independent.

## Candidate controlled-time architecture

Existing run-owned clocks, readiness notifications, manual schedulers and Go virtual-network testing provide a starting point ([current seams and limits](../development/test-determinism.md#10-future-extension-accelerated-scenario-execution-296)). They are not a distributed production clock. Investigate the smallest reusable extension that satisfies the following invariants:

- Per-execution logical time and isolated participants; no process-global clock changing unrelated scenarios.
- Advance only to the next eligible logical deadline once all relevant runnable work, pending messages, scheduled callbacks and releases have been accounted for. A thread waiting, an empty socket or a quiet trace does not establish quiescence. A released but unscheduled participant is runnable; process all effects that can occur at the current logical instant before moving further.
- Clock advancement and readiness transitions must not race undetected; ties have explicitly justified ordering, or the applicable alternatives are explored rather than assumed equivalent. Uninstrumented participants cannot be asserted quiescent.
- Preserve actual fault phase, request attribution, ordering, independent witnesses, complete required client observations, cancellation and cleanup. A logical deadline is not a proof of absence or permission to resume a checkpoint.
- Keep real wall/monotonic infrastructure clocks for process supervision, physical joins, external I/O bounds and watchdogs. Evidence distinguishes logical time, real time and sequence/causality. Clock and infrastructure failures fail closed.
- Refuse configurations that cannot honor their required timing semantics; never silently fall back to another mode or substitute a different timing interpretation.

Explore KESTREL-owned hold/stall timers separately from native kfake timers (Fetch completion, group membership and rebalancing, transaction expiry, retention). Existing Go `testing/synctest` and `Spec.Network` can accelerate tests of actual in-process implementations but cannot establish quiescence of arbitrary external TCP processes. A coordinated production clock, real network readiness and cross-process communication require a separate design.

An optional time-aware client should preserve the native protocol, state machines, retry logic, idempotence, transactions, group coordination and public API. Prefer existing client clock, scheduling and readiness seams over rewriting client behavior. A patched dependency needs an explicit pin, narrowly scoped modifications, qualification and maintenance rationale. Do not replace the very implementation under test or its relevant timers with a simulated substitute; arbitrary SUT clocks remain uncontrolled unless the SUT explicitly cooperates. Real-time execution with an unmodified client remains available and qualified independently.

Investigate using the existing Go controlled-network implementation first; explore native Java clients and multi-process cooperation only with evidence of feasibility and useful consumer workflows.

## Qualification and measurement

The future qualification design must distinguish two comparisons:

1. **Kafka fidelity:** qualified real Kafka and ordinary simulated execution establish the same semantic obligations with comparable fault, protocol and independent state evidence under [ADR-0009](../adr/0009-conformance-contract.md).
2. **Acceleration fidelity:** the same behavioral experiment under qualified accelerated settings or logical time matches the applicable native real-time baseline. If the configuration differs, qualify the relevant behavior under that configuration against a suitable real-Kafka reference as well; do not inherit a result from another configuration by assumption.

Compare actual outcomes, causality, fault occurrence, time-boundary behavior, retry identity, group lifecycle, transaction state, complete readback and forbidden effects as required by the definition. Do not require identical timestamps or independent event interleavings. Keep exact real-time/TCP/production-client integration checks for claims controlled execution cannot establish. Include negative controls for premature advancement, latent duplicates, suppressed required traffic, incomplete evidence, unsupported participants and cleanup; neither a timeout nor a skip proves behavioral equivalence.

A future accepted provenance/qualification contract must identify exact scenario revision and parameters, KESTREL/backend and Kafka versions, effective timing configuration, client implementation (including patch identity), workload and execution/time semantics. Do not change the existing fidelity record or advertise a capability until the corresponding contract is accepted and verified.

Evaluate the user-facing objective on representative real-SUT suites (normal traffic, producer recovery, consumer groups, transactions and genuine time-boundary cases) with equivalent obligations and reproducible environments. Compare against ordinary simulation and real Kafka where comparable; report per-action real and, where available, logical durations, end-to-end wall time, successful throughput, resource use, setup/cleanup and non-passing outcomes at stated concurrency. Track the internal build separately. Set measurable regression budgets from baselines; aspirational speedups are not verified claims or new release gates.

## Decision boundaries

[ADR-0012](../adr/0012-scenario-runner.md) and [ADR-0017](../adr/0017-remote-control-api.md) continue to govern execution and public outcomes; [ADR-0018](../adr/0018-kfake-extension-strategy.md) governs vendor/backend changes. The [API design policy](../policy/API_DESIGN.md) requires review of the complete Java and remote timing/admission model before changing those surfaces. This document does not approve a clock protocol, modified client, additional kfake patch, fork, new backend, new release gate or change to an accepted ADR. Candidate mechanisms may fail feasibility; the product objective of fast, faithful tests remains.
