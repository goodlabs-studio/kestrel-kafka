# Execution lifecycle, cleanup and concurrency

## What starts and what stops

For a Java and JUnit test, the KESTREL extension owns the resources:

1. It starts a backend registry and, for the kfake backend, extracts the packaged sidecar process, verifies its checksum and launches it. You configure none of this; naming the backend (`@KestrelTest(backend = "kfake")`) is enough.
2. For each test it builds one `Kestrel` facade over that registry; every run it starts, and every cluster it opens, is the facade's. For each scenario the facade opens a cluster of its own, establishes observation, prepares the initial rules, explicitly starts and awaits your workload, restores the owned rules, closes the session, drains the trace and judges the assertions.
3. When the test ends, the facade is closed (a run still going is cancelled and the clusters still open are closed); when the test run ends, the registry and the sidecar stop with it.

The packaged-consumer acceptance test checks that no Go toolchain is needed on the path, that the sidecar is extracted into the run's own cache and that no sidecar process or stray file is left behind. (In normal use the extracted executable stays in a shared cache between runs; see [where KESTREL keeps files](../getting-started/install.md#where-kestrel-keeps-files).) ([acceptance project](../../../kestrel-consumer-acceptance/build.gradle.kts)).

For the remote API the host is a separate process: it is started with a credential verifier on standard input, announces its address, serves `kestrel.remote.v1` and begins shutdown when its standard input is closed. Shutdown stops admitting new sessions and runs; the host attempts bounded run termination and releases owned clusters. Failed release or incomplete termination is a diagnostic, not evidence of successful cleanup. See the [remote quickstart](../getting-started/remote.md). The remote API is experimental and its host is distributed in the verified archive, not separately on Maven Central ([ADR-0017](../../adr/0017-remote-control-api.md)).

For the standalone Java facade, close each `RunHandle` or `ExternalRun` and the owning `Kestrel` environment.
A borrowed registry remains caller-owned; the facade owns the runs and clusters it opens. Managed actor sessions
close their native clients on the workload thread, including after failures and cancellation. External workload
clients remain caller-owned. A caller must stop its traffic and release its clients; cancellation is not evidence
that a late response was consumed. See [managed actors](../using/managed-actors.md).

## Cleanup

- The runner owns every attempted arming (including an effect-unknown arm). It stops and joins work actors before restoring owned rules in reverse arming order. A surviving work actor prevents restoration; an unanswered cleanup operation is an infrastructure failure. Restoration is bounded and its diagnostics are retained ([ADR-0012](../../adr/0012-scenario-runner.md)).
- The cluster belongs to its scenario; the registry retains ownership of a resource whose release failed. Confirmed process death establishes release, not a complete trace.
- A deadline and a cancellation are checked at operation boundaries. Your workload should honour thread interruption: the runner interrupts it when the run ends but does not forcibly stop it.

## Concurrency

Scenarios may run at the same time. The quickstart test class runs four tests concurrently on one registry and one sidecar process; each scenario has a cluster of its own, so none can see another's faults or traffic.

Rules that follow:

- A rule is scoped to its own cluster; there is no global fault state to reset between tests.
- Sequential steps run in declaration order. Parallel branches have structured actor scopes and barriers establish causal order. Workload activation occurs only at `StartWorkload`; `AwaitWorkload` joins its completion. Cooperative checkpoint arrival/resume is the only supported boundary for late rule arming. A normal mutation requires quiescence; explicit active-workload mutation does not guarantee ordering relative to individual requests.
- Using the cluster handle directly has its own concurrency and closed-state rules ([ADR-0014](../../adr/0014-cluster-handle.md)).
- Remote hosts limit sessions and runs. Hosting for several principals, or beyond loopback, is not built ([ADR-0017](../../adr/0017-remote-control-api.md)); one process sharing its own child host between concurrent scenarios is the supported shape, and [Run many scenarios efficiently](../using/efficient-hosts.md) says what that costs, what to account for and how to bound it.

## When something goes wrong in the lifecycle

| Symptom | Likely outcome |
| --- | --- |
| The sidecar cannot be found or its checksum does not match | An infrastructure failure naming it, never a skip. |
| The workload throws or returns nothing | `InfrastructureError`. |
| The scenario is badly defined | `Invalid`. |
| The scenario reaches or exceeds its deadline | `Failed` (deadline exceeded). |

See [Assertions and outcomes](outcomes.md). The first row is verified by the packaged backend-failure acceptance tests in the [acceptance project](../../../kestrel-consumer-acceptance/).

## Further reading

- [ADR-0016: the resource model](../../adr/0016-resource-model.md) (accepted as the foundation; sections beyond it remain proposed).
- [ADR-0014: the cluster handle](../../adr/0014-cluster-handle.md).

## Caller-owned resources

For imperative Java, close the `Kestrel` environment and each `ClusterHandle`. A handle closes its cluster; one environment can own several handles. An explicitly borrowed registry remains caller-owned. The tracked fault lifecycle knows only rules armed through it. On an exception, stop the workload, attempt disarm, check residuals and release the handle. An uncertain arm or release is not a successful cleanup. If close fails, the handle remains open and release may be retried. If the caller needs negative claims, finish the trace instead of closing first; take witnesses while the session is open.

For remote control, the host instance identifies the lifetime in which operation records and session/run IDs are meaningful. Use the same idempotency key and request for a retried mutation; inspect the result, not just the RPC status. A host restart is not reconciliation of an old operation. Host shutdown, session release, stream completion and retained evidence are separate facts. The host cannot guarantee cleanup after hard process termination.

See [imperative control](../using/imperative.md) and [external integration](../using/external-harness.md) for examples.
