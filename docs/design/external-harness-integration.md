# Using KESTREL from an external test harness

Status: a mapping of what the **accepted** `kestrel.remote.v1` surface (ADR-0017, Experimental) already offers to a harness that owns its own scenario and wants KESTREL for the Kafka side only: a cluster, a fault, evidence. It adds no API and no endpoint written for one consumer. The same lifecycle is exercised as one ordered test, `TestExternalHarness_aProviderCanBeUsedForAScenarioItOwnsFromDeclarationToRelease` (`kestrel-tests/remote-go/conformance`), by a Go client that has nothing but the generated stubs.

## The lifecycle, step by step

| A harness needs to | The remote surface | Proven by |
| --- | --- | --- |
| declare the topology and capabilities it needs | `CreateSession` with `ClusterSpec` and `declared_capability_ids` | C15 |
| be told, structured and before provisioning, what the backend cannot do | an `UNSUPPORTED` result naming the missing capability ids (a successful operation, recorded like any other) | C15 |
| learn the addresses its workload connects to | `Opened.bootstrap_servers` (a set of endpoints can be requested through `ClusterSpec`) | C42, C43 |
| arm a Kafka fault | `Faults.ArmFault` (request rules), `ArmConnectionRule` (connection rules) | C35 to C55, C115 to C123 |
| run its own workload and learn that the fault happened | `Faults.WaitFault` (`fired`, `timed_out`, never silence read as absence); the event stream | C42, C43 |
| read independent evidence of what the cluster holds | `State.ReadState` (offsets, committed offsets, topology), with a frontier placing it against the trace | C24 to C34 |
| observe fault application and recovery | `Events.Subscribe`, a gap-free per-session stream; `FinishSession` returns the complete trace or says it is incomplete | C42, C43 |
| hold a request or response and release it on its own signal | `HoldRequest`, `WithholdResponse`, `ReleaseHold` | C56 to C70 |
| release faults and close, whatever happened | `DisarmAllFaults` (a non-empty `residual` is never a clean disarm), `CloseSession` (idempotent) | C54, C42, C43 |
| tell a lost answer from a refusal | every mutation takes an idempotency key; an uncertain backend outcome is `UNRESOLVED`, never success | C1 to C23 |

The harness owns its workload, its synchronisation with other components, its assertions and its verdict. KESTREL never controls a component that is not Kafka, so a compound scenario is the harness arming a KESTREL fault, doing its own disruption, and collecting KESTREL's evidence afterwards.

## What it must keep in mind

- **Reachability is explicit.** The bootstrap address is the one the host of the KESTREL process reaches. A workload in another network (a container, a pod) gets the address only if the harness makes it reachable: `ClusterSpec.endpoints` chooses the bind host and the advertised host, and nothing is assumed.
- **Evidence is not a verdict.** A fault accepted is not a fault applied (`WaitFault` returns the application, or says it did not see one); a witness says what the backend stated, with the guarantee it can give; only the complete trace of a finished session shows that something never happened.
- **A session is a lease.** It is the principal's resource, ended by `CloseSession`, by the host exiting, or by losing the control connection; the host releases every cluster when its input ends. There is no way to attach to a cluster that something else started.

## Gaps (not worked around)

| Gap | Consequence |
| --- | --- |
| No caller-supplied correlation label on a session or a fault | the harness correlates by its own idempotency keys and by the session and rule ids it chose or received; `DefinitionProvenance.revision` exists on scenario runs only |
| No attach to an existing cluster or external endpoint | a harness starts its cluster through KESTREL; sessions have no "adopt" operation |
| Transaction API faults, ISR/replication effects, broker restarts and controller election | not advertised by kfake, so a scenario that needs them is refused `UNSUPPORTED` before it starts (ADR-0011) |
| A real-Kafka backend with the full vocabulary | the real Kafka backend (ADR-0021) offers a small set (Produce faults at `BEFORE_APPLY` and `BEFORE_SEND`, observation, partition offsets); a run that needs more, such as a `recovery` assertion (response errors) or the phase between apply and response, ends `UNSUPPORTED` at preflight naming the capability; a scenario run does not return the witness address that an opened session does (`Opened.witness_bootstrap_servers`, ADR-0017) |
| Publication | the host is not a published artifact; it travels only in a pin |
