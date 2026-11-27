# Cluster and topic configuration for a test

Every scenario declares the Kafka cluster it needs. KESTREL starts that cluster on a **backend** (today the kfake simulator, packaged with KESTREL) and gives your workload its bootstrap address. The cluster belongs to that one scenario: no other test can see its faults or its traffic, which is what allows tests to run at the same time ([lifecycle](lifecycle.md)).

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
