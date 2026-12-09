# Recipe: handle a scenario the backend cannot run

**Problem:** My scenario needs a fault or an observation that the backend does not provide. How do I make sure it is
reported honestly, never as a pass, and what are my choices for a suite that runs on several backends?

## Scenario

* **Given** a scenario whose rule returns an error at the `before-send` phase, which the `kfake` backend does not advertise (it advertises only typed response patches at that phase);
* **When** the scenario is run;
* **Then** KESTREL stops at preflight, before any cluster is started, with outcome `Unsupported`; the test fails and
  its message names the missing capability.

## Prerequisites

The setup of the [Java quickstart](../getting-started/java.md). Nothing else: the point is that the capability is
absent.

## Implementation

The scenario differs from the passing one only in the phase of its rule:

```java title="A scenario the packaged backend cannot honour (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:scenario-unsupported"
```

By default the JUnit adapter fails the test with `ScenarioNotVerifiedError` and names what is missing:

```java title="Unsupported is a failure by default (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-unsupported"
```

If your suite deliberately runs on backends of different capability, you can opt in, per class or per method, to an
**explicit abort**. JUnit reports it as skipped, with a message that says it was aborted and not passed:

```java title="Unsupported as an explicit skip (excerpt)"
--8<-- "kestrel-consumer-acceptance/src/test/java/example/consumer/PackagedScenarioTest.java:test-skip"
```

## Verification

* **Fault application:** none occurs. Preflight compares the capabilities the scenario requires (the rule's phase and
  action, and what each assertion declares) with the backend's advertised set, before anything runs.
* **Client behaviour:** your workload is never started.
* **Final outcome:** `Unsupported` carrying the missing capability identifiers and the stage (`PREFLIGHT`).

## Expected result

| Outcome | Default policy | With `UNSUPPORTED_IS_SKIP` |
|---|---|---|
| `Unsupported` | the test fails with `ScenarioNotVerifiedError` | the test is aborted (skipped), reported as "aborted, not passed" |
| `Passed` | the test passes | the test passes |

In no configuration does an unsupported scenario count as a pass.

## Limitations

* A skipped scenario is unproven. Track skips in your reports; a suite in which everything is skipped has verified
  nothing.
* The set of capabilities a backend advertises is declared by the backend itself (for `kfake`, in
  [`capability.go`](../../../kestrel-backends/kfake/adapter/capability/capability.go)) and may grow; this recipe uses
  the absence of a before-send error answer only as an example that is true of the packaged backend today.

## The same refusals over the remote API

The outcomes are the same, but they arrive differently:

* `ValidateScenario` is independent of any backend, so it **succeeds** for a definition a backend cannot run, and lists the capabilities the definition requires (`required_capability_ids`). It is not a backend preflight.
* `CreateRun` succeeds, and the run later becomes terminal with outcome `UNSUPPORTED`, the stage `PREFLIGHT` and the missing capability identifiers. Nothing ran and no workload started. For a short time the run is `RUNNING` without bootstrap servers, so poll until it is terminal or has published its bootstrap servers before you cancel it: a cancellation in that window can end as `INFRASTRUCTURE_ERROR`.
* A session that declares a capability the backend lacks has a successful operation whose typed result is `unsupported`, not a gRPC error.
* A refusal that is a gRPC error (an unknown `schema_version`, an unknown required feature, an unknown backend) carries an `ErrorDetail`; branch on its `kind`.
* `GetCapabilities` lists the host's features, not the capability identifiers of each backend. Read a definition's required capability identifiers from its validation result or from the [generated capability reference](../../generated/inventory/capabilities.md).

## Related APIs

* [Java consumer API reference](../../reference/java-api.md): `ScenarioOutcome.Unsupported`, `SuitePolicy`,
  `InapplicablePolicy`, `CapabilityRequirement`, `ScenarioNotVerifiedError`.
* Concepts: [capabilities and unsupported operations](../concepts/capabilities.md), ADR-0004 (linked there).
