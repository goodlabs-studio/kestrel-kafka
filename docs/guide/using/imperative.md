---
description: Open an isolated Kafka test cluster, inject a protocol fault, and inspect the evidence from your own test harness.
---

# Imperative cluster control

Choose this mode if your existing test framework owns the system under test, its workload, the sequence of interventions and the verdict. KESTREL supplies an isolated cluster, fault control, cluster changes and evidence. You do not create a `Scenario`.

## Java: open a handle and exercise a real client

Start with the [Java setup](../getting-started/java.md). The first method of the standalone `FirstClusterTest` from the Java quickstart is the smallest learning example: open an isolated cluster, use an ordinary Kafka producer and check the returned metadata. It does not yet test a fault or prove record contents.

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/FirstClusterTest.java:first-cluster"
```

Copy the complete file from the quickstart into your consumer test project and run the first test. The caller owns the `Kestrel` environment and cluster handle; try-with-resources closes both even when an assertion fails. `clusters().open(...)` throws if the cluster cannot open; use `tryOpen(...)` when you need to handle the typed `ClusterOpening` result explicitly. Use `ClusterRequest.requiring(...)` to declare required capabilities before opening.

## Add a fault and prove it fired

The second method in the same file adds a before-apply error, a retrying client, a bounded wait for the actual fault and a complete trace. Only the rule and its phase are KESTREL-specific: the producer is an ordinary Kafka client.

```java
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/FirstClusterTest.java:first-fault"
```

Run it from the same consumer project:

```sh
gradle test --tests example.consumer.FirstClusterTest.recoversFromOneBeforeApplyError -Pkestrel.staging=build/kestrel/repo -Pkestrel.version=<version>
```

This checks the acknowledged send, the recorded applied phase, one fault application and release of the tracked rule. It does not claim exact record contents or identical retry identity; choose the stronger lost-acknowledgement experiment when those are the claim. `waitFired` can replay an event recorded before the wait; a timeout is not a negative assertion.

## Map the control operations

| Task | Java handle | Remote service |
|---|---|---|
| Open | `kestrel.clusters().open(...)` / `tryOpen(...)` | `Sessions.CreateSession` |
| Connect workload | `bootstrapEndpoints()` | `Opened.bootstrap_servers` |
| Install and manage tracked faults | `faults()` (`arm`, `awaitHeld`, `armed(scope)`, `disarmAll(scope)`) | `Faults.ArmFault`, `ArmConnectionRule`, `WaitFault`, `ReleaseHold`, `DisarmAllFaults` (with `scope`) |
| Apply a cluster change | `mutations()` | `Cluster.ExecuteMutation` |
| Wait for evidence | `events()` | `Events.Await` / `Subscribe` |
| Inspect state | `state().snapshot(...)` | `State.ReadState` |
| Finish evidence and release | `finish()` | `Sessions.FinishSession` |
| Release without finishing evidence | `close()` | `Sessions.CloseSession` |

`cluster.faults()` is the tracked lifecycle and the ordinary path. A connection rule has its own handle (`ConnectionRuleHandle`, whose only evidence is a refusal), a hold rule's hold is a handle of its own (`awaitHeld`, then `release()` with an explicit outcome; disarming the rule never releases it), and `disarmAll(scope)` covers `REQUEST_RULES`, `CONNECTION_RULES` or `ALL`, with residuals reported rather than hidden. The raw port is the explicit `spi().rawFaults()`: raw rules are not included in the lifecycle ledger or its disarm-all report. Build the rule with the factories, which name the phase in the method: `Faults.failBeforeApply(id, Selectors.produce("orders", 0).build(), code)`, `Faults.loseResponseAfterApply`, `Faults.holdRequest`, `Faults.withholdResponse`, `Faults.patchResponse`. For negative evidence claims, finish instead of just closing, and require a complete trace. Capture state witnesses before ending the session. If an operation has an uncertain effect, resolve or fail the experiment; do not treat a timeout as proof of non-application.

For a full fault experiment, see [lost acknowledgements](../recipes/lost-acknowledgement.md). For an external harness, including network reachability, idempotency and cleanup, see [external integration](external-harness.md).
