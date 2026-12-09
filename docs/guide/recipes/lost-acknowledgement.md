---
description: Test that an idempotent Kafka producer recovers from a Produce response lost after the write was applied, without storing the record twice.
---

# Recover from an applied Produce with a lost acknowledgement

![An idempotent producer sends a record, KESTREL applies the Produce and loses the response, the producer retries, and KESTREL judges recovery from recorded events and an independent read of the log.](../../assets/lost-acknowledgement-experiment.svg)

## Behavior

A producer may see a closed connection after the broker has already stored its record. It cannot know whether the write happened. If it resends the record naively, the log holds it twice. An idempotent producer must instead retry the same batch identity, so the broker recognises the retry and stores the record once.

* **Given** an isolated, empty partition and an unmodified idempotent producer with `acks=all`,
* **when** the first Produce to the partition is applied and its connection is then closed before the response is written,
* **then** the producer must still report success, **and** KESTREL must find that the fault was applied exactly once, that the producer retried the same batch identity, and that the partition holds the record exactly once.

## Example

All of the following is excerpted from one executable test, [`PackagedLostAcknowledgementTest.java`](../../../kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java). It consumes only the published artifacts, so it is also the file to copy into your own project: the complete file, with its imports, is below. Set up the project as described in [Install KESTREL](../getting-started/install.md) and the [Java quickstart](../getting-started/java.md).

??? example "Complete file: PackagedLostAcknowledgementTest.java"

    ```java title="PackagedLostAcknowledgementTest.java (complete file)"
    --8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java"
    ```

Note that `TopicPartition` here is KESTREL's `studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition`, not the Kafka client's class of the same name.

The workload is an ordinary producer. It knows nothing about KESTREL:

```java title="The workload (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java:lost-ack-workload"
```

The scenario injects the fault, lets the workload run to completion, and then reads the partition itself:

```java title="The scenario (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java:lost-ack-scenario"
```

```java title="The test (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java:lost-ack-passes"
```

## Evidence

The verdict is `Passed` only when all five assertions hold. The first four are KESTREL's own evidence; the last is a client claim, kept apart from it.

| Assertion | What justifies it |
|---|---|
| Fault applied once | The recorded `FaultApplied` event for the rule: the Produce was applied, then the connection was closed. A client that merely finished proves nothing about this. |
| Retry with the same identity | The recorded Produce requests: one batch, the same producer identity and sequence, sent again after the fault. |
| One record in the partition | The end offset, read through a witness no fault rule can see. |
| Exact log contents | The partition log, read independently: one record, with the expected value. |
| The producer reported success | The workload's own report. It does not replace the evidence above. |

## A negative control

A framework that only passes correct clients is not much of a test. The second test in the same file keeps every premise (an idempotent producer, the same applied fault) and breaks only the recovery. Its application sees the send fail and resends the record from a *new* producer, which has a new identity. The broker cannot recognise the resend, so the record is stored twice.

```java title="The defective application (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java:lost-ack-defective-workload"
```

```java title="The test (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedLostAcknowledgementTest.java:lost-ack-fails"
```

The application was told its resend succeeded, and that claim is the one assertion that passes. The experiment still fails because the independent evidence shows two records: the end offset and the log contents differ, and the retry-identity check reports that the resend did not preserve the original batch identity. This is why a client's own report is never taken as the verdict.

Disabling idempotence is not a valid negative control for this experiment. A non-idempotent producer is outside the premises of an applied-then-lost Produce: KESTREL's retry-identity oracle does not accept that combination when you construct it, so such a scenario cannot be authored, let alone failed.

## Limitations

* The backend is a Kafka protocol simulator. The result shows how your producer reacts to an applied-then-lost response on the packaged backend, not that a real broker behaves identically. The comparison with Apache Kafka for a related lost-acknowledgement variant is recorded in the [fidelity catalogue](../../conformance/fidelity-catalogue.tsv) and described in [capabilities and fidelity](../concepts/capabilities.md). It does not extend to this variant.
* The scenario is a single record on one partition with one producer. A high end offset of one is evidence about this controlled log, not about offsets in general.
* The defective application depends on client timeouts to make the first send fail. The Java client's behavior here is the point of the experiment, but a different client library needs its own configuration to reproduce a failed first send.
* To check exact record contents at several points of a longer workload, or to run the experiment from another language, use the catalogue scenario `produce.after-apply-response-loss-retry` (see [Use the scenario catalogue](../using/catalogue.md)), whose revision 4 reads exact records at two boundaries. The imperative Go version over the remote API is [`fault_test.go`](../../../kestrel-tests/remote-go/conformance/fault_test.go); it is a conformance fixture, not a standalone example.
