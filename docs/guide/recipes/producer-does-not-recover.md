# Recipe: detect a producer that does not recover from a retriable error

**Problem:** A producer configured without retries (or with retries that do not cover the error) can receive failed sends when a broker answers with a retriable error. How do I make my test fail, and say which send failed?

## Scenario

* **Given** the same cluster and fault as in [the recovery recipe](producer-recovers.md);
* **When** a producer with `retries` = 0 sends three records;
* **Then** the first send fails, the application assertion does not hold, the outcome is `Failed`, and the JUnit
  adapter fails the test with a message naming the failed send.

## Prerequisites

The same as [the recovery recipe](producer-recovers.md). The only difference is the workload's configuration.

## Implementation

The workload is built by the same helper with a different argument; the scenario and the assertions are identical.
The test expects the adapter to throw `ScenarioFailedError`:

```java title="The test (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-fails"
```

Note what is **not** asserted: the test does not hide the failure. It asserts that KESTREL *reports* it, with an
outcome of `Failed` and the detail `record 0 failed with ...`. In your own suite, a scenario that fails is simply a
failing test; wrapping it in `assertThrows`, as this example does, is how KESTREL proves the failure path works.

## Verification

* **Fault application:** the protocol assertion still holds for the fault itself (applied once, caused by its
  match); the run is not failing because the fault was missing.
* **Client behaviour:** with no retries the client does not send the Produce again, so the evidence differs from the
  passing run (the protocol assertion also reports the Produce count it saw).
* **Final outcome:** the application assertion fails with `record 0 failed with <exception class>`.

## Expected result

| Outcome | Meaning |
|---|---|
| `Failed` (this recipe) | the producer did not recover; the test fails with the failed send named |
| `Passed` | would mean the producer recovered; with `retries` = 0 it should not |
| `Unsupported` | the backend cannot run the scenario; not a failure of your producer, and not a pass |

## Limitations

* The failure shown is for a client that does not retry. A client that retries but exhausts its delivery timeout
  would fail differently (for example with a timeout exception); the assertion reports the exception class it saw.
* The same simulator caveat as in [the recovery recipe](producer-recovers.md#limitations) applies.

## Related APIs

* [Java consumer API reference](../../reference/java-api.md): `ScenarioFailedError`, `ScenarioOutcome.Failed`,
  `AssertionResult`.
* Concepts: [assertions and outcomes](../concepts/outcomes.md).

This test checks the application result and protocol trace, not a durable log witness. A failed acknowledgement is not generally proof that a record was absent from Kafka.
