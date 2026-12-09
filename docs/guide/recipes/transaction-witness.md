---
description: Test open, committed and aborted Kafka transaction visibility boundaries with independent offset witnesses.
---

# Inspect transaction visibility boundaries

**Problem.** An open transaction should hold back the last stable offset; ending it should advance that boundary. That alone does not prove which records a consumer can see.

**Given / when / then.** Produce inside a transaction, capture partition-offset state while open, end the transaction and capture state again. Judge the ordered witnesses; repeat for commit and abort and require that reversed witness order does not pass.

**Implementation.** The [remote conformance contract C110](../../../kestrel-tests/remote-go/conformance/group_tx_test.go) uses a local fixture and an unmodified transactional Kafka producer.

```go
--8<-- "kestrel-tests/remote-go/conformance/group_tx_test.go:transaction-witness"
```

**Verification and limits.** Both commit and abort release the open-transaction boundary. The oracle does not claim record contents or distinguish visible committed records from aborted records. For exact final read-committed and read-uncommitted log views use the transaction visibility [catalogue entry](../using/catalogue.md). Neither experiment establishes concurrent multi-partition atomicity or transaction coordinator failure recovery. See [capabilities](../concepts/capabilities.md).
