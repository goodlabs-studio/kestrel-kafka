# Execution lifecycle, cleanup and concurrency

## What starts and what stops

For a Java and JUnit test, the KESTREL extension owns the resources:

1. It starts a backend registry and, for the kfake backend, extracts the packaged sidecar process, verifies its checksum and launches it. You configure none of this; naming the backend (`@Kestrel(backend = "kfake")`) is enough.
2. For each scenario it opens a cluster of its own, arms the rules, starts your workload, waits for the steps, closes the session, waits for a complete trace and judges the assertions.
3. When the test class ends, the registry and the sidecar stop with it.

The packaged-consumer acceptance test checks that no Go toolchain is needed on the path, that the sidecar is extracted into the run's own cache and that no sidecar process or stray file is left behind ([acceptance project](../../../kestrel-consumer-acceptance/build.gradle.kts)).

For the remote API the host is a separate process: it is started with a credential verifier on standard input, announces its address, serves `kestrel.remote.v1` and shuts down cleanly, releasing every cluster and stopping the sidecar, when its standard input is closed. See the [remote quickstart](../getting-started/remote.md). The remote API is experimental and its host is not published ([ADR-0017](../../adr/0017-remote-control-api.md)).

## Cleanup

- Every fault rule the runner arms is disarmed however the run ends: after the workload, on a failed step, on a deadline or on cancellation, in last-armed-first order. The runner waits a bounded time for this, and a failure to restore never masks the original failure ([ADR-0012](../../adr/0012-scenario-runner.md)).
- The cluster belongs to its scenario and is released when the run ends.
- A deadline and a cancellation are checked at operation boundaries. Your workload should honour thread interruption: the runner interrupts it when the run ends but does not forcibly stop it.

## Concurrency

Scenarios may run at the same time. The quickstart test class runs four tests concurrently on one registry and one sidecar process; each scenario has a cluster of its own, so none can see another's faults or traffic.

Rules that follow:

- A rule is scoped to its own cluster; there is no global fault state to reset between tests.
- Within one scenario, steps run in order on one thread, and the workload runs on its own thread once the first rule is armed.
- Using the cluster handle directly has its own concurrency and closed-state rules ([ADR-0014](../../adr/0014-cluster-handle.md)).
- Remote hosts limit sessions and runs, and shared hosting is not built ([ADR-0017](../../adr/0017-remote-control-api.md)).

## When something goes wrong in the lifecycle

| Symptom | Likely outcome |
| --- | --- |
| The sidecar cannot be found or its checksum does not match | An infrastructure failure naming it, never a skip. |
| The workload throws or returns nothing | `InfrastructureError`. |
| The scenario is badly defined | `Invalid`. |
| The scenario takes longer than its deadline | `Failed` (deadline exceeded). |

See [Assertions and outcomes](outcomes.md). The first row is verified by the packaged backend-failure acceptance tests in the [acceptance project](../../../kestrel-consumer-acceptance/).

## Further reading

- [ADR-0016: the resource model](../../adr/0016-resource-model.md) (accepted as the foundation; sections beyond it remain proposed).
- [ADR-0014: the cluster handle](../../adr/0014-cluster-handle.md).
