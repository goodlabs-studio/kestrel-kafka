# Assertions and outcomes: what a pass means

## Three kinds of assertion

A scenario's assertions decide the verdict. There are three kinds; choose according to the behavioral claim:

- A **protocol assertion** reads the recorded trace: "the fault was applied exactly once, caused by its match, and the client sent a Produce again".
- An **application assertion** reads the trace and what your workload returned: "every record was acknowledged despite the injected error".
- An **evidence assertion** also reads named state witnesses: "the partition contains exactly the expected records".

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:assertion-application"
```

Injecting a fault alone establishes nothing. A test that never checks the fault was applied can pass because the fault never happened; a test that only checks the trace can pass while the application lost data. Assert both ([evidence](evidence.md)).

## Outcomes

Every way a run can end is a distinct outcome. **Only `Passed` is success.**

| Outcome | Meaning |
| --- | --- |
| `Passed` | Every assertion held, on a complete trace. |
| `Failed` | An assertion did not hold, or the deadline passed. Carries every result. This is the answer for "the producer did not recover". |
| `Unsupported` | The backend cannot do something the scenario requires ([capabilities](capabilities.md)). The scenario did not run. |
| `Inapplicable` | The Kafka release targeted does not have the behaviour. |
| `Invalid` | The scenario itself is wrong (for example, no assertions, or a rule armed after the wait for the request it selects). Never skippable. |
| `Cancelled` | The run was interrupted. |
| `InfrastructureError` | KESTREL could not produce trustworthy evidence (lost events, a workload that threw, a backend contract violation). |

A scenario with no assertions proves nothing and cannot pass. Unsupported, invalid and inconclusive outcomes are never presented as equivalent to success ([ADR-0004](../../adr/0004-capability-negotiation-and-no-silent-pass.md), [ADR-0012](../../adr/0012-scenario-runner.md)).

## In JUnit

The JUnit 5 adapter maps outcomes to test results. `Passed` is a passing test; `Failed` throws `ScenarioFailedError`; `Unsupported` throws `ScenarioNotVerifiedError`. A suite may choose to turn `Unsupported` or `Inapplicable` into a skip, which is reported as an explicit abort, never as a pass.

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-passes"
```

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-fails"
```

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-skip"
```

## Precedence

When more than one thing applies, a cancelled run is reported as cancelled, then a passed deadline as a failure, then the assertions' verdict. A run that reaches its absolute deadline never passes, including an operation that completes exactly at that deadline. In parallel, branch outcomes use fixed precedence and declaration order to break ties, not completion order. Cleanup failure or incomplete termination is not evidence of success; diagnostic assertions remain separate from verdict assertions. A typed backend cancellation or refusal carrying suppressed cleanup failures is reported as infrastructure failure at the execution-service boundary. The exact precedence and restoration rules, including proposed contract clarifications pending review, are in ADR-0012.

## Further reading

- [ADR-0012: the scenario runner](../../adr/0012-scenario-runner.md) holds the complete outcome table.
- [ADR-0004: capability negotiation and the outcome taxonomy](../../adr/0004-capability-negotiation-and-no-silent-pass.md).
- Recipes: [producer recovers](../recipes/producer-recovers.md), [producer does not recover](../recipes/producer-does-not-recover.md).

A remote run can retain typed evidence after termination; the run report is a summary, not the evidence archive. When an outer harness drives an external workload, a readback a catalogue definition declares is judged by the engine from what the workload reports; its other business checks remain part of the final test verdict even if the engine passes. See [terminal run evidence](../../design/terminal-run-evidence.md).
