# Observations and evidence: knowing what the client and the broker did

Injecting a fault does not establish that your test passed. A test is only as good as the **evidence** it judges, and in KESTREL that evidence is a recorded **trace** of events from the backend, not what the test thread happened to see.

## The trace

While a scenario runs, the backend records an ordered stream of events. The ones a resilience test uses most:

| Event | What it tells you |
| --- | --- |
| Rule armed | A fault rule was installed and is counting. |
| Request observed | The broker received a request of a given API (for example a Produce, a retry included). |
| Rule matched | A request matched an armed rule's selector and trigger. |
| Fault applied | The rule's action was actually carried out for that request. |
| Response written | A complete response frame was handed to the transport; this is not proof of client receipt. |
| Connection closed | A connection ended, with the reason (for example because a fault closed it). |

The full vocabulary, ordering and retention rules are in [ADR-0006](../../adr/0006-observation-contract.md). A test never counts occurrences itself: counting is the backend's job and the trace reports it ([ADR-0005](../../adr/0005-request-identity-and-occurrence-counting.md)).

## Correlation

Events refer to each other. A fault-applied event records which rule-matched event caused it, and a match refers to the request it matched, so an assertion can say "this fault was applied because that match happened for that request", not just "some fault was applied sometime". The protocol assertion of the quickstart does exactly that and then checks that the client sent the Produce again:

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:assertion-protocol"
```

## Complete traces and lost events

Assertions are judged only on a trace known to be complete. When the steps and workload are done, the runner closes the session and waits for the subscription to complete. An event that was lost, a gap in the sequence or a subscription that never completes is an `InfrastructureError`: a lost event is never read as an event that did not happen ([ADR-0012](../../adr/0012-scenario-runner.md)).

## Unknown attribution

A backend may be unable to tie a response to a particular request. The kfake backend attributes each request by kfake's own request identity, so it distinguishes even byte-identical requests and does not currently set the marker, but the model keeps it for backends that cannot. When it applies, the trace says so, with a marker that a request's response attribution is unknown, rather than guessing. The contract forbids guessed attribution; an assertion that needs the attribution cannot treat an unknown as a known ([ADR-0006](../../adr/0006-observation-contract.md), [ADR-0013](../../adr/0013-kfake-transport-view.md)).

A subscription admitted before session closure drains retained events, subject to credit and retention. A fresh public subscription to a closed session is refused; backend-local replay of retained history is distinct from public admission. Failure or lost evidence is not a normal completion, even with no outstanding event credit.

For the remote API, items in a trace that a client does not recognise are handled by a tiered rule: informational ones are counted and preserved, and anything that could affect a verdict (outcome kinds, terminal states, error kinds) makes the client fail closed rather than treat it as success ([ADR-0017](../../adr/0017-remote-control-api.md), experimental).

## State and application evidence

Besides the trace, a test can read **state witnesses** (for example committed offsets or partition end offsets) where the backend advertises them, and the application's own workload returns what *it* saw, for example how each record ended:

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:assertion-application"
```

A complete test combines the two: protocol evidence says what happened on the wire, application evidence says what your code made of it. See [Assertions and outcomes](outcomes.md).

## Further reading

- [ADR-0006: the observation contract](../../adr/0006-observation-contract.md)
- [The verification recipe](../recipes/verify-fault-applied.md)
