---
description: Verify Kafka consumer group rebalance after membership changes using ordered group witnesses.
---

# Verify a consumer group rebalance

**Problem.** A consumer group should settle after membership changes, not merely continue polling.

**Given / when / then.** Take a group witness after the first member joins. Start a second member and wait for assignment callbacks establishing the new assignment. Take a second witness and judge group recovery. Compare a negative control where no second member joins.

**Implementation.** The [remote conformance contract C109](../../../kestrel-tests/remote-go/conformance/group_tx_test.go) uses a fixture and an ordinary franz-go client. The fixture constructs typed steps and assertions and waits for their completion; it is not a public SDK.

```go
--8<-- "kestrel-tests/remote-go/conformance/group_tx_test.go:group-rebalance"
```

**Verification.** The positive run must pass; the negative run must fail with the reported missing rebalance. Witnesses need a frontier and the assertion checks group recovery, not just the fact that a callback fired. This is membership-triggered recovery in the qualified simulator contract, not evidence of real-Kafka fidelity, arbitrary cooperative rebalance protocols or coordinator failover. For quiescent coordinator movement and explicit commit retry see [catalogue](../using/catalogue.md).
