# Synchronization and deterministic execution

Deterministic fault selection, scenario orchestration and application scheduling are different things. KESTREL counts matching requests at the backend, executes a validated step graph and records facts. It does not control when an arbitrary Kafka client retries or when an operating system schedules its threads.

## Choose the synchronization mechanism

| Need | Use | What it does not establish |
|---|---|---|
| Observe the nth matching request | `PrepareObservation` then `AwaitObservation` | A matching request does not prove a successful response |
| Know that an armed fault fired | Fault lifecycle wait or matching trace event | A timeout is not proof the fault never fired |
| Stop traffic between phases | Cooperative workload checkpoint and resume | The checkpoint is a caller claim, not automatic enforcement of silence |
| Pause one request before apply or withhold its response | Hold action and explicit release | Other traffic is not necessarily paused |
| Order independent scenario branches | Explicit barriers | No ordering of independent requests is implied |
| Bound a hung experiment | Deadline | Time elapsed does not prove an event occurred |

## A cooperative workload in phases

```text
 Runner                           Workload
 StartWorkload -----------------> drive initial traffic
 AwaitWorkloadCheckpoint <------- finish in-flight work; arrive at checkpoint
 take before witness              no traffic until resumed
 mutate or arm rule
 take after witness
 ResumeWorkload ----------------> drive next phase
 AwaitWorkload <----------------- return report
```

The workload must stop background traffic as well as complete its foreground operations if it claims quiescence. Java uses `WorkloadDriver.Cooperative` and its checkpoint callback; the remote equivalent is `SignalWorkload.checkpoint` followed by waiting for the named resume grant in the run. An ordinary signal is a claim, not a cooperative checkpoint. Do not use a signal as permission to arm a late rule during active traffic.

Prepare observations and initial faults before activating the workload. Waiting for an observation does not start the workload. An observation recorded before its await is still available; repeating the await does not rearm the observation. After workload activation, late arming requires an established cooperative checkpoint.

## Composition

Sequential steps establish program order. Parallel branches need explicit causal barriers when one branch depends on another. Conflicting unordered effects and ambiguous witness dependencies are invalid; the runner validates the definition before provisioning. Parallel joins use `WAIT_ALL`; a deadline is absolute and completing exactly at it is too late to pass. Use repetitions and fragments only where the resulting dependencies remain unambiguous.

See the [portable example](../recipes/portable-scenarios.md) for a ready checkpoint and explicit resume, [holds](../recipes/holds.md) for request-level intervention, and [group recovery](../recipes/group-recovery.md) for evidence synchronized with assignment events. The full [cooperative workload contract](../../design/cooperative-workload-phases.md) and [deterministic execution design](../../design/deterministic-execution.md) give the precise rules.
