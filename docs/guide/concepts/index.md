# Core concepts for testing a Kafka application with KESTREL

These pages explain the few ideas you need to write a resilience test, from the point of view of someone testing a Kafka producer, consumer or application. They use Kafka terms first (producer, retry, partition, offset commit, rebalance, transaction, connection) and introduce KESTREL's words only where a test needs them.

They are explanations, not contracts. Where a rule matters in detail, the page links the accepted architecture decision record (ADR) that states it. Nothing here redefines a public API: signatures come from the [Java reference](../../reference/java-api.md) and the [remote schema reference](../../generated/proto/remote-v1/remote-v1.md), and every code excerpt is a named region of a source file that CI compiles and runs.

| Page | The question it answers |
| --- | --- |
| [Scenarios and steps](scenarios.md) | What is one test, and what does it consist of? |
| [Cluster and topics](cluster.md) | What Kafka cluster does my application talk to? |
| [Fault rules](faults.md) | How do I make a specific request fail, and when? |
| [Capabilities and unsupported operations](capabilities.md) | What if the backend cannot do what my test needs? |
| [Observations and evidence](evidence.md) | How do I know what the client really sent and what the broker answered? |
| [Assertions and outcomes](outcomes.md) | What does a pass mean, and what are the other results? |
| [Lifecycle, cleanup and concurrency](lifecycle.md) | What starts, what stops, and can tests run at once? |

If you have not run a test yet, start with the [Java quickstart](../getting-started/java.md) or the [remote-control quickstart](../getting-started/remote.md), then come back.

## A note on status

The Java consumer API and the JUnit 5 adapter are implemented and verified by the packaged-consumer acceptance tests. The remote consumer API, `kestrel.remote.v1`, is accepted as an experimental, pre-1.0 contract, implemented except for what ADR-0017 lists under "What is not built", and its host is not published ([ADR-0017](../../adr/0017-remote-control-api.md)). The [ADR index](../../adr/README.md) is the only place that states how far each decision is implemented.
