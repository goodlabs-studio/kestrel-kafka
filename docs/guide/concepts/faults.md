# Fault rules: matching a request, choosing a phase, applying an action

A **fault rule** says: when the broker receives this request, at this point in handling it, do this instead of the normal thing. Rules are how a test produces "the first Produce to `orders-0` fails with NOT_LEADER_OR_FOLLOWER" or "the broker drops the connection after applying the write but before answering".

A rule has four parts.

## 1. A selector: which request

A selector names a Kafka API (Produce, Fetch, OffsetCommit and so on), and can narrow to a topic and partition. For some APIs it can narrow further, for example an OffsetCommit by the consumer group it carries. What a rule can select is exactly what the backend advertises: a selector the backend cannot evaluate is refused, never approximated ([ADR-0005](../../adr/0005-request-identity-and-occurrence-counting.md)).

## 2. A trigger: which occurrence

Kafka clients retry, so "a Produce" is not specific enough. The trigger counts occurrences of the selected request, for example "the 1st", and is counted by the backend, from the moment the rule is armed, within a declared scope (the quickstart counts per topic partition; the remote example counts across the cluster). The excerpt below selects the first Produce to `orders` partition 0.

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:scenario-recovers"
```

A rule with a count of one fires once, so a client that retries sees the fault once and then a normal answer. That is what makes a recovery test possible.

## 3. A phase: when, relative to the broker applying the request

| Phase | Meaning | Example use |
| --- | --- | --- |
| Before apply | The broker has the request but has not applied it. | An error response to a Produce: the record is not written. |
| After apply | The broker applied the request and the answer is what is changed. | A write that succeeded but whose acknowledgment never reaches the producer. |
| Before send | A phase the vocabulary has, but which the packaged kfake backend does not advertise for the error fault used in the quickstart. | A scenario that needs it is `Unsupported`: see [unsupported capabilities](../recipes/unsupported-capabilities.md). |

Phases matter because retrying after "not applied" and retrying after "applied, acknowledgment lost" have different consequences, for example duplicate records for a non-idempotent producer.

## 4. An action: what happens

Actions available depend on the backend and the phase, and each is a separate capability. The ones the kfake backend declares include returning a Kafka error code, closing or resetting the connection, refusing new connections, stalling or throttling bytes on a connection, and holding a request or its response until released. Their ids are listed in [`capability.go`](../../../kestrel-backends/kfake/adapter/capability/capability.go) (`Advertised()`), qualified by phase, API and action, and a backend advertises an id only when a contract test proves it ([ADR-0004](../../adr/0004-capability-negotiation-and-no-silent-pass.md)). Where an id is absent, the operation is unsupported and fails explicitly; it is never faked.

## Precedence and cleanup

If several armed rules match a request, the earliest armed wins. Every rule a scenario arms is disarmed however the run ends: after the workload, after a failed step, on a deadline or a cancellation ([ADR-0012](../../adr/0012-scenario-runner.md)). A test that uses the cluster handle directly arms and disarms rules itself ([ADR-0014](../../adr/0014-cluster-handle.md)).

## Proving the fault happened

A rule that never matched, or matched but was never applied, does not show that your application handled anything. Judge the fault from the recorded evidence: see [Observations and evidence](evidence.md) and the [verification recipe](../recipes/verify-fault-applied.md).

## Further reading

- [ADR-0015: the fault model](../../adr/0015-fault-model.md) (decision accepted; implementation Partial, see the [ADR index](../../adr/README.md)).
- [ADR-0005: request identity and occurrence counting](../../adr/0005-request-identity-and-occurrence-counting.md).
