# Author and share a portable scenario

**Problem.** You need a reusable Kafka resilience test that is not in the built-in catalogue. Keep its definition in your own test repository; neither registering it with a host nor modifying KESTREL is required. Use the same validator, capabilities and execution engine as the catalogue. For Java-native composition see the [Java quickstart](../getting-started/java.md); for transport and host setup see the [remote quickstart](../getting-started/remote.md).

## Given, when, then

Given an isolated one-partition topic and a ready native Kafka producer, when the first Produce is disconnected **before** application, then its retry must be acknowledged and exactly one record, with a null key and value `hello`, must remain. A typed parameter names the fault rule, a reusable fragment defines the interruption, and an explicit checkpoint prevents application traffic from starting before arming. The definition is backend-neutral; the target must support before-apply disconnect, observation and a complete log witness. This differs from an after-apply lost acknowledgement.

```textproto
--8<-- "kestrel-tests/remote-go/contracts/portable-record-recovery.textproto:portable-record-recovery"
```

## Execute the definition

The [remote quickstart](../getting-started/remote.md) supplies the host launcher and prerequisites. Copy `portable_recipe_test.go` alongside `quickstart_test.go` and keep the definition in the sibling `contracts` directory. Use generated bindings from the same verified distribution; no KESTREL Go module dependency or SDK is needed. The test calls `ValidateScenario`, checks the derived capabilities, then calls `CreateRun`. It establishes readiness, signals the checkpoint, waits for explicit resume and drives the native producer. After completion it requires the expected outcome and trace, matching definition digest and retained evidence.

??? example "Executable consumer workflow"

    ```go
    --8<-- "kestrel-tests/remote-go/quickstart/portable_recipe_test.go:portable-recipe-test"
    ```

From the consumer module, with the verified pin's host classpath and Java launcher configured:

```bash
go test ./quickstart -run '^TestQuickstartPortableRecipe_ExternalDefinition$' -count=1 -v
```

The ordinary build and pinned consumer verification include the example. The correct payload must pass; the intentionally wrong payload must yield `Failed` at the exact-log assertion while the retry and applied-fault checks still pass. A timeout, unsupported capability or invalid result is not the expected negative control. The Java gRPC test loads the same definition with Apache Kafka's Java producer; the real-Kafka Go gate changes only the execution target. Its real-Kafka execution requires the managed provisioner and Docker; it must not silently substitute kfake.

## Extend further

Use typed definition parameters and fragments for bounded variation; use the existing Java assertion interface for Java-native custom semantics. A remote consumer can compose the supported wire assertions and perform additional application-specific checks after the engine verdict. New server-side assertion kinds or fault mechanisms require an explicit public contract and backend qualification; arbitrary executable plugins are not part of the portable wire model.

## Limits

This tests the chosen request boundary and final exact record state. It is not proof of arbitrary scheduling determinism, concurrent transaction atomicity, all Kafka versions, or equivalence of different fault mechanisms. Quiescence at the ready checkpoint is a workload obligation. A complete evidence archive means the archive is complete, not that an unsuccessful run passed. See [capabilities](../concepts/capabilities.md) and [outcomes](../concepts/outcomes.md).
