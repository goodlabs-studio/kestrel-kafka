# Capability requirements and unsupported operations

Not every backend can do everything a Kafka failure test might ask for. KESTREL makes that explicit instead of letting a test quietly pass without having exercised anything.

## The idea

- A **capability** is a named thing a backend can do: arm a fault of a given kind on a given API, observe a given event, read a given piece of cluster state, apply a given cluster change.
- A scenario **requires** capabilities. Some are derived from the steps it contains (the fault you inject needs the matching fault capability); assertions declare what evidence they need.
- A backend **advertises** a capability only when a contract test proves it. What is not advertised is unsupported.
- Before anything runs, KESTREL compares what the scenario requires with what the backend advertises. If something is missing, the result is `Unsupported`, naming the missing capability, and the test fails by default.

An unsupported operation fails explicitly. It is never emulated, never skipped silently and never reported as a pass ([ADR-0004](../../adr/0004-capability-negotiation-and-no-silent-pass.md)).

## An assertion states what evidence it needs

The protocol assertion of the quickstart declares that it needs observation, and the three observation events it reads. A backend that cannot record those events cannot support the scenario, and the result says so rather than judging an empty trace.

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:assertion-protocol"
```

## What an unsupported scenario looks like

The next excerpt is a scenario that asks for a before-send error answer, which the packaged kfake backend does not advertise. It is built to be refused.

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:scenario-unsupported"
```

And this is how the JUnit adapter reports it:

```java title="PackagedScenarioTest.java (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-unsupported"
```

The test fails with a message that names the stage (`unsupported at PREFLIGHT`) and the missing capability. See the [unsupported capabilities recipe](../recipes/unsupported-capabilities.md) for the whole story, including how a suite can opt into skipping, which is an explicit abort and never a pass.

## Inapplicable is a different answer

`Unsupported` says the backend cannot do something. `Inapplicable` says the Kafka release the scenario targets does not have the behaviour at all (for example, a feature that does not exist in that version). Both fail the build by default, and both can be turned into an explicit skip by a suite policy ([ADR-0007](../../adr/0007-kafka-compatibility.md)).

## Where to look up what a backend supports

- Authoritative for kfake: the single declaration file [`capability.go`](../../../kestrel-backends/kfake/adapter/capability/capability.go), whose `Advertised()` function returns every capability the backend honours. There is no second registry in this documentation.
- The Java vocabulary the scenarios use: `CoreCapabilities` and `ObservationCapabilities` in the [Java reference](../../reference/java-api.md).
- Behaviour compared with real Apache Kafka: the [fidelity catalogue](../../conformance/fidelity-catalogue.tsv) (see also [ADR-0009](../../adr/0009-conformance-contract.md)).

## Further reading

- [ADR-0004: capability negotiation and the outcome taxonomy](../../adr/0004-capability-negotiation-and-no-silent-pass.md)
- [ADR-0003: the backend portability contract](../../adr/0003-backend-portability-contract.md)

## Separate support from fidelity

| Dimension | How to check |
|---|---|
| API vocabulary | Java/remote API references |
| Managed executor support | `scenarios().preflight(request)` with the bound definition, executor and target: its executor part reports unsupported actions or profiles, refused before provisioning |
| Backend advertisement | [Generated capability matrix](../../generated/inventory/capabilities.md) and session capabilities |
| Applicability | Target Kafka release and compatibility requirements |
| Acceptance | Contract implementation status in the ADR index |
| Real-Kafka fidelity | Fidelity catalogue, including variant, release, client and recorded configuration |
| Example coverage | [Testing recipes](../recipes/index.md) |

KESTREL owns generic fidelity qualification to enable fast downstream tests, not the product-specific verdict. A changed timing profile or modified client is not automatically qualified by results from an ordinary real-time configuration.

Static advertisements are upper bounds: a configured session may expose fewer capabilities. A matching capability set is not enough to establish that a target version or runtime configuration is applicable. Remote host features are also negotiated separately. Never infer one dimension from another.
