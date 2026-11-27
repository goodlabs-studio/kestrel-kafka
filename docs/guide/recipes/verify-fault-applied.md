# Recipe: verify that a fault was applied and the client sent the requests you expect

**Problem:** A resilience test that injects a fault but never checks that the fault fired proves nothing: if the rule
did not match, the producer "recovers" from an error that never happened. How do I assert on recorded evidence that
the fault was applied, why it was applied, and what the client then did?

## Scenario

* **Given** a rule armed on the first Produce request of `orders-0`, and a backend that records what it receives and
  what it does;
* **When** the scenario runs against your client;
* **Then** the recorded trace holds exactly one fault application, caused by that rule's match, followed by further
  Produce requests from the client.

## Prerequisites

* The setup of the [Java quickstart](../getting-started/java.md).
* Observation capabilities: `observation.events`, and the event types `fault-applied`, `rule-matched` and
  `request-observed`. The assertion **declares** them, so a backend that cannot record them makes the scenario
  `Unsupported` instead of letting the assertion pass on an empty trace.

## Implementation

A *protocol assertion* judges the recorded trace of the cluster; it never looks at what the test thread saw.

```java title="A protocol assertion over recorded evidence (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:assertion-protocol"
```

An *application assertion* judges what the workload reported, here beside the trace:

```java title="An application assertion over the workload's observations (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:assertion-application"
```

## Verification

The protocol assertion establishes three separate facts, and fails with a message that says which one is false:

1. **The fault was applied:** `FaultApplied` events for the rule number exactly one.
2. **It was applied because the rule matched:** each `FaultApplied` names a `RuleMatched` event as its cause
   (correlation by event identity, not by timing).
3. **The client behaved as expected:** the trace holds at least one more `RequestObserved` Produce than there are
   records.

The failure message includes the counts it saw (`applied 0 time(s), caused by a match: ..., Produce requests seen: N`),
so a rule that never fired is a visible failure, not a silent pass.

## Expected result

| Outcome | Meaning |
|---|---|
| `Passed` | all facts hold and the application assertion holds too |
| `Failed` | a fact does not hold; the detail names it |
| `Unsupported` | the backend cannot record one of the declared events; nothing is asserted on missing evidence |

## Limitations

* The trace holds what the **backend** observed on its side of the protocol; it is not a capture of a real broker's
  behaviour.
* Evidence that cannot be attributed to a rule or request is reported as unattributed rather than guessed; see
  [Observations and evidence](../concepts/evidence.md) and ADR-0006.
* The assertion matches the rule by its identifier (`not-leader-once`), so renaming the rule means updating the
  assertion.

## Related APIs

* [Java consumer API reference](../../reference/java-api.md): `ProtocolAssertion`, `ApplicationAssertion`,
  `ScenarioEvent` (`FaultApplied`, `RuleMatched`, `RequestObserved`), `CapabilityRequirement`,
  `ObservationCapabilities`.
* Concepts: [observations and evidence](../concepts/evidence.md),
  [assertions and outcomes](../concepts/outcomes.md).
