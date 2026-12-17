---
description: Test that an idempotent Kafka producer recovers from a Produce response lost after the write was applied, without storing the record twice.
---

# Recover from an applied Produce with a lost acknowledgement

![An order-publishing application sends a record, KESTREL injects a lost Produce response, the producer retries, and KESTREL judges recovery from recorded events and an independent read of the log.](../../assets/lost-acknowledgement-experiment.svg)

## Behavior

A producer may see a closed connection after the broker has already stored its record. It cannot know whether the write happened. If it resends the record naively, the log holds it twice. An idempotent producer must instead retry the same batch identity, so the broker recognises the retry and stores the record once.

* **Given** an isolated, empty partition and an order-publishing application using an idempotent producer with `acks=all`,
* **when** the first Produce to the partition is applied and its connection is then closed before the response is written,
* **then** the application must report success and acknowledge offset zero, **and** KESTREL must find that the fault was applied exactly once, that the producer retried the same batch identity and received a successful response, and that the partition holds exactly the expected record at offset zero.

## Example

The executable test is [`PackagedLostAcknowledgementTest.java`](../../../kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java). It consumes only the version-aligned packaged artifacts. This recipe demonstrates a native Java workload; for the reusable consumer-bound catalogue form see [bind a catalogue revision](../using/catalogue.md#discover-bind-and-run-from-java). Copy the test and the example application below into your own project, or substitute your own application with the same behavioral contract. Set up the project as described in [Install KESTREL](../getting-started/install.md) and the [Java quickstart](../getting-started/java.md).

??? example "Complete file: PackagedLostAcknowledgementTest.java"

    ```java title="PackagedLostAcknowledgementTest.java (complete file)"
    --8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java"
    ```

Note that `TopicPartition` here is KESTREL's `studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition`, not the Kafka client's class of the same name.

The system under test is [`OrderPublisher.java`](../../../kestrel-consumer-acceptance/src/main/java/example/consumer/OrderPublisher.java), a separate application component using an ordinary Kafka producer. It knows nothing about KESTREL; its caller provides the bootstrap servers and invokes `publish`.

??? example "Complete file: OrderPublisher.java"

    ```java title="OrderPublisher.java (complete file)"
    --8<-- "kestrel-consumer-acceptance/src/main/java/example/consumer/OrderPublisher.java"
    ```

The scenario injects the fault, lets the application workload run to completion, and then reads the partition itself:

```java title="The scenario (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java:lost-ack-scenario"
```

The test binds the application to KESTREL’s advertised broker endpoints, invokes its normal publishing operation and reports the observed result. It does not implement the retry itself. `Scenarios.run()` enforces the scenario verdict; no additional result assertion is needed.

```java title="The test (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java:lost-ack-passes"
```

## Evidence

The verdict is `Passed` only when every declared obligation holds. The protocol and state checks are independent of the application’s report; the latter establishes what its caller observed. The number of assertions is not part of the consumer contract.

| Assertion | What justifies it |
|---|---|
| Fault applied once | The recorded `FaultApplied` event for the rule: the Produce was applied, then the connection was closed. A client that merely finished proves nothing about this. |
| Retry with the same identity | The recorded Produce requests: one batch, the same producer identity and sequence, sent again after the fault, with no response written for the original request and a clean response to a retry. |
| One record in the partition | The end offset, read through a witness no fault rule can see. |
| Exact log contents | The partition log, read independently: exact log boundaries `[0, 1)`, one record at offset zero, with a null key and the expected value. |
| The application reported success | The normal `publish` call returned successfully; a failure or timeout is not success. |
| The application acknowledged offset zero | The returned offset agrees with the expected independently verified record location. |

## A negative control

A framework that only passes correct clients is not much of a test. The second test in the same file keeps every premise (an idempotent producer, the same applied fault) and breaks only the recovery. Its application sees the send fail and resends the record from a *new* producer, which has a new identity. The broker cannot recognise the resend, so the record is stored twice.

```java title="The defective application (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java:lost-ack-defective-workload"
```

```java title="The test (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java:lost-ack-fails"
```

The negative control requires evidence that the fault occurred and that the application reported success. The experiment still fails: the resend did not preserve the original batch identity, the independent witnesses show two records, and the application acknowledges the second offset instead of the original one. This is why a client's own report is never taken as the verdict.

Disabling idempotence is not a valid negative control for this experiment. A non-idempotent producer is outside the premises of an applied-then-lost Produce: KESTREL's retry-identity oracle does not accept that combination when you construct it, so such a scenario cannot be authored, let alone failed.

## Limitations

* The backend is a Kafka protocol simulator. The result shows how your producer reacts to an applied-then-lost response on the packaged backend, not that a real broker behaves identically. The comparison with Apache Kafka for a related lost-acknowledgement variant is recorded in the [fidelity catalogue](../../conformance/fidelity-catalogue.tsv) and described in [capabilities and fidelity](../concepts/capabilities.md). It does not extend to this variant.
* The scenario is a single record on one partition with one producer. A high end offset of one is evidence about this controlled log, not about offsets in general.
* The defective application depends on client timeouts to make the first send fail. The Java client's behavior here is the point of the experiment, but a different client library needs its own configuration to reproduce a failed first send.
* To check exact record contents at several points of a longer workload, or to run the experiment from another language, use the catalogue scenario `produce.after-apply-response-loss-retry` (see [Use the scenario catalogue](../using/catalogue.md)), whose revision 10 (a typed plan) reads exact records at two boundaries. The imperative Go version over the remote API is [`fault_test.go`](../../../kestrel-tests/remote-go/conformance/fault_test.go); it is a conformance fixture, not a standalone example.
