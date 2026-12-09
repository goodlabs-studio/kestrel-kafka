---
description: Test recovery after a Kafka Produce response is lost after apply, with fault and partition offset evidence.
---

# Recover from an applied Produce with a lost acknowledgement

**Problem.** A producer may see a connection failure after the broker has already applied its write. A retry can duplicate a record if idempotence does not work. This is not equivalent to a before-apply error.

**Given / when / then.** Given an isolated empty partition and an idempotent client, disconnect the selected Produce after apply, then require the client to obtain success and the partition high watermark to be one. Require the fault's phase and a complete lifecycle trace.

**Implementation.** Start with the standalone generated-RPC example in [external integration](../using/external-harness.md). The following complementary imperative Go conformance example uses `f`, a local fixture wrapping generated RPCs. It is not a standalone SDK example. See [external harness integration](../using/external-harness.md) for setup and lifecycle; the source is [fault_test.go](../../../kestrel-tests/remote-go/conformance/fault_test.go).

```go
--8<-- "kestrel-tests/remote-go/conformance/fault_test.go:after-apply-recovery"
```

**Verification.** The successful client call, typed after-apply fault, high watermark and complete trace are separate checks. A high watermark of one in this controlled experiment is not an exact record-content witness or a check of retry identity. For those stronger claims, use revision 4 of the [catalogue](../using/catalogue.md), including its external readback checks. The after-apply disconnect is not the real-Kafka before-send withholding variant; see [fidelity](../concepts/capabilities.md).
