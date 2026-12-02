# Cluster and topic configuration for a test

A `ClusterSpecification` describes the Kafka environment; it is an immutable value, not an open cluster. KESTREL provisions an isolated **session** on a backend when a scenario runs or an imperative caller opens a cluster. The backend is selected separately: the packaged kfake simulator, or the [real Apache Kafka backend](../real-kafka-backend.md). Each session has its own faults, state and bootstrap endpoints.

## What you declare

| Setting | Meaning for your test |
| --- | --- |
| Brokers | How many brokers the client can see. One is enough for a producer retry test; more are needed to move a leader or a coordinator. |
| Topics | Each topic with its partition count. The quickstart uses one topic, `orders`, with one partition. |
| Kafka target | The Kafka release the cluster should behave as (for example 3.7). A scenario whose requirements the target cannot meet is reported as inapplicable, not run ([capabilities](capabilities.md), [ADR-0007](../../adr/0007-kafka-compatibility.md)). |

In the Java quickstart the specification is the `SPEC` constant at the top of the workload excerpt:

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:workload"
```

In a remote scenario the same information is the `cluster` block of the definition:

```textproto title="cross-client.textproto (complete scenario definition)"
--8<-- "kestrel-tests/remote-go/contracts/cross-client.textproto:remote-scenario-definition"
```

## Topic configuration and cluster changes

Topic-level settings, topic creation and deletion, and broker changes (a broker added or removed, a broker made unavailable) are advertised by the backend as separate capabilities, and a scenario that needs one the backend does not advertise is `Unsupported`. The authoritative list for the kfake backend is its single declaration file, [`capability.go`](../../../kestrel-backends/kfake/adapter/capability/capability.go) (`Advertised()`). Do not assume a Kafka feature is available because it is a Kafka feature.

## What a simulated cluster is not

The kfake backend is a simulator, not Apache Kafka. Its behaviour is compared with real Apache Kafka only for the scenarios the [fidelity catalogue](../../conformance/fidelity-catalogue.tsv) marks `Reproduced`, and each row states its limits. A passing scenario shows how your client reacts to a precisely injected condition on this backend; it is not a claim about a production cluster.

## Further reading

- [ADR-0011: the kfake backend](../../adr/0011-kfake-backend.md) and [ADR-0003: the backend portability contract](../../adr/0003-backend-portability-contract.md).
- [ADR-0014: the cluster handle](../../adr/0014-cluster-handle.md), for opening a cluster without running a scenario.

## Resources and values

| Kind | Examples | What to remember |
|---|---|---|
| Values | Specification, scenario definition, rule definition | Describing an object does not install or provision it |
| Resources | Registry/host, session, rule installation, hold, subscription, run | Identity, ownership and lifetime matter |
| Evidence | Recorded events, completed traces, state witnesses | Each has a scope and completeness or consistency guarantee |
| Views | Fault status, run status, operation record | A status is not a substitute for the evidence required by an assertion |

A registry or host owns sessions; a caller or runner has responsibility for the sessions it opens. Rules, holds and subscriptions are scoped to a session. Runs own their sessions: a catalogue or ordinary scenario run does not grant the caller an imperative handle to that session. Evidence retained after execution follows separate retention rules. See [ownership](lifecycle.md) and [imperative control](../using/imperative.md).
