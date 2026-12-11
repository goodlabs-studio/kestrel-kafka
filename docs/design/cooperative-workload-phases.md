<a id="cooperative-workload-checkpoints-proposed"></a>

# Cooperative workload checkpoints

Status: accepted under ADR-0012 and ADR-0017 in the #316 alpha.3 review (2026-12-01).

## Consumer workflow and guarantees

Given a cooperative workload with no traffic in flight (including its own background actors) at checkpoint `before-retry`, when it arrives, the runner's `AwaitWorkloadCheckpoint` completes; while paused the scenario may arm a new fault or observation or mutate/read the cluster; only after the scenario executes `ResumeWorkload` may the workload initiate the next traffic. A checkpoint is a caller's claim about its own quiescence, not broker evidence. Actual effects are still judged on the complete trace. An uncooperative client cannot be made deterministic by this API.

Given an ordinary workload, a scenario requiring checkpoints is invalid before provisioning. Given a cooperative workload that returns before all checkpoints are completed, arrives out of order, or arrives twice, the run cannot pass. A missing arrival is bounded by the scenario deadline; cancellation interrupts the waiting workload and does not issue a resume. An intervention failure never resumes the workload. The existing run cleanup contract still applies.

## Shared domain and API

A checkpoint consists of a unique `AwaitWorkloadCheckpoint(name)` and corresponding `ResumeWorkload(name)` on the mandatory top-level path between StartWorkload and AwaitWorkload. No nested/conditional/repeated checkpoints, overlapping pauses or unmatched resumes. Interventions may use existing validated composition while paused. AwaitObservation and ReleaseHold require active traffic and are forbidden while paused; AwaitSignal may coordinate unrelated external activities but must not imply workload progress. Rule preparation is legal before startup or inside a proved pause; an ordered checkpoint does not prove prior rules have ceased matching. IDs remain one-arming. The existing restrictions on unordered effects remain. Existing mutation steps during active traffic are not retroactively redefined by this slice; auditing them remains necessary.

Java `WorkloadDriver.Cooperative` receives the run-owned `Checkpoints` interface: `names()` declares selected mandatory checkpoints in order, `checkpoint(name)` arrives and blocks until resumed. It must be called by the driver thread after joining/stopping traffic actors. Ordinary `WorkloadDriver` is the same lifecycle with no checkpoints. No separate scenario engine.

Remote `ScenarioStep.await_workload_checkpoint` and `resume_workload` encode the same steps. The `SignalRun` RPC (which replaced `SignalWorkload`, #525 S4) carries the arrival as its own variant, `checkpoint_arrival`, separate from the named barrier and the completions. Activation publishes selected checkpoint names with endpoints. An arrival is accepted only for the next checkpoint; repeated accepted arrivals are idempotent. The remote workload must stop traffic before signalling and wait for the name in `Run.resumed_workload_checkpoints` before issuing more traffic; the signal response alone is not permission. `Run.arrived_workload_checkpoints` records accepted arrivals; `RunEvent.workload_checkpoint_changed` reports arrival and resume. Final completion before all checkpoints resume is refused. A terminal run grants no new permission. The remote driver bridges this handshake to the same Java checkpoint controller. A client receiving a terminal run must stop, even if a previous checkpoint was resumed.

Feature `scenario.workload-checkpoint.v1` is a host feature; no new backend capability is implied. Existing fault/mutation/observation capability derivation applies unchanged. The fields are additive; the schema remains Experimental v1. Definitions and fingerprints include checkpoint names. Java and remote report equivalent runtime outcomes. Not supported: distributed virtual time, automatic Kafka client pause, repeated/reentrant checkpoints, or holding a request across a claimed quiescent checkpoint. No consumer-product-specific coordination.
