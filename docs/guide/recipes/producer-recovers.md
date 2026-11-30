# Recipe: verify that a producer recovers from a retriable Kafka error

**Problem:** When a broker answers a Produce request with a retriable error such as `NOT_LEADER_OR_FOLLOWER`, does my
producer retry and eventually get every record acknowledged, without losing or failing a record?

## Scenario

* **Given** a one-broker cluster with a topic `orders` (one partition), and a rule that answers the first Produce
  request for `orders-0` with `NOT_LEADER_OR_FOLLOWER` before it is applied;
* **When** an unmodified `KafkaProducer` (`retries` = 5) sends three records;
* **Then** the cluster's recorded evidence shows the fault applied exactly once, caused by the rule's match, and at
  least four Produce requests (the failed one, then the client's retries and the other records); **and** the
  application saw every record acknowledged.

## Prerequisites

* The setup of the [Java quickstart](../getting-started/java.md): the pin, the build and the JUnit adapter.
* Backend capabilities, checked before the scenario runs: fault arming, the `before-apply` phase with the
  `return-error` action for Produce, and the observation events `fault-applied`, `rule-matched` and
  `request-observed` (the `kfake` backend provides them; see
  [Capabilities](../concepts/capabilities.md)). If one is missing the outcome is `Unsupported`, never a pass.

## Implementation

The workload is your producer, the scenario is the fault and a wait, the assertions judge the run. All are excerpts
of one executable test file,
[`PackagedScenarioTest.java`](../../../kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java).

```java title="The workload: an ordinary producer (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:workload"
```

```java title="The scenario: the fault, then wait for the retry (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:scenario-recovers"
```

```java title="The test (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-passes"
```

The two assertions are shown in [Verify that the fault was applied](verify-fault-applied.md).

## Verification

The test passes only when **all** of these hold:

* **Fault application (protocol evidence):** exactly one `FaultApplied` event for the rule, whose cause is a
  `RuleMatched` event. A run in which the fault never fired cannot pass.
* **Client behaviour (protocol evidence):** at least `records + 1` Produce requests were observed, so the client did
  send again after the error.
* **Final outcome (application):** each of the three sends completed without an exception.

## Expected result

| Outcome | Meaning |
|---|---|
| `Passed` | the fault was applied once, the client retried, and every record was acknowledged |
| `Failed` | an assertion did not hold; the message says which, for example `record 0 failed with TimeoutException`; see [a producer that does not recover](producer-does-not-recover.md) |
| `Unsupported` | the backend lacks a capability the scenario needs; nothing was proven; see [unsupported capabilities](unsupported-capabilities.md) |

Only `Passed` is success.

## Limitations

* The backend is a Kafka *protocol simulator*, not a real Kafka cluster: it shows how your client reacts to the error
  response, not how a real broker would arrive at it. Whether real Kafka behaves identically is not claimed here
  (real-Kafka conformance is partial; see the
  [fidelity catalogue](../../conformance/fidelity-catalogue.tsv) and
  [Pinned consumption](../../development/pinned-consumption.md)).
* The example turns idempotence off so that a retried record is a plain re-send. A producer with idempotence or
  transactions is a different behaviour and is not covered by this recipe.
* The scenario targets Kafka 3.7 behaviour (`KafkaTarget.of(3, 7)`).

## Related APIs

* [Java consumer API reference](../../reference/java-api.md): `Scenario`, `Step`, `FaultRule`, `RuleAction`,
  `RequestSelector`, `ProtocolAssertion`, `ApplicationAssertion`, `ScenarioOutcome`.
* Concepts: [fault rules](../concepts/faults.md), [assertions and outcomes](../concepts/outcomes.md).
