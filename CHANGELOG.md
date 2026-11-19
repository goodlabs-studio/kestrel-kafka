# Changelog

All notable changes to KESTREL are recorded here, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/) with the pre-release stages of
[ADR-0008](docs/adr/0008-consumer-api-distribution-release.md). Pre-1.0, a minor release may break the
public API; every break is listed.

A release adds a `## [<version>]` section here. The release workflow refuses a release version that has
none, and publishes this section as the release notes.

## [Unreleased]

Nothing has been released. The artifacts of ADR-0008 can be built and verified locally
(`./gradlew :kestrel-dist:verifyDistribution`), and none has been published.

### Added

- The cluster handle awaits and finishes (B1 stage 1, #54, ADR-0014 amendment P1, P2, P4): `ClusterHandle.events().await(AwaitQuery, Duration)` waits by position for an event of a closed vocabulary (`EventMatch`) and returns a sealed `Awaited` (`Matched`, `TimedOut`, `Lost`, `Closed`; a timeout or a close is never evidence of absence), and `ClusterHandle.finish()` opens a recording subscription from sequence 1 before it releases the cluster, then drains, and returns a sealed `FinishedTrace` (`Complete` carrying an `EventTrace`, or `Incomplete` with a reason and the prefix); a second call returns the recorded result. Both are default methods that throw `CapabilityMissing` on a handle that does not offer them. `now()` is not implemented (see ADR-0014).
- Connection identity (#120, ADR-0006 section 6): an opaque, session-scoped `ConnectionId` on `RequestObserved`, `ResponseWritten` and `ConnectionClosed`, with the capabilities `observation.field.{request-observed,response-written,connection-closed}.connection`, an optional `connection_id` on the control protocol (additive to version 1) and a three-valued `EventTrace` filter.
- The fault lifecycle (#68): `FaultLifecycle` and `FaultHandle` (`ClusterHandle.faultLifecycle()`) with hit counts, a bounded wait that is safe against the event preceding the call (`FaultWait`), `FaultLifecycle.disarmAll()` and `disarm` that leave nothing armed through the lifecycle (the ledger knows only rules armed through it, not rules armed through the raw port); an arm that throws is treated as effect-unknown (disarmed by its own id, or kept reported as potentially residual); `StepScenarioRunner` restores every rule a run armed, including one whose arm call threw, however the run ends, within a bounded cleanup time.
- A fault the scenario arms is judged on the complete trace (ADR-0004, ADR-0012): never matched is `Invalid`, matched but not executed is `InfrastructureError`.
- A scenario that arms a rule after a `WaitFor` for a request the rule can select is `Invalid` (#13).

- Typed backend errors (#160, ADR-0004, ADR-0010): additive `BackendError` kinds `NotFound`, `AlreadyExists`, `InvalidArgument`, `ResourceExhausted`, `Unresolved` (a mutating call whose effect is unknown: arm, disarm and mutations, with the cause `TIMEOUT`, `TRANSPORT`, `BACKEND_REPORTED` or `UNRECOGNISED_ERROR_KIND`) and `Unrecognised` (an error kind this side does not know), and `BackendError.kind()`, the stable name of each. The control protocol stays version 1 with additive `ControlError.Kind` values (`CLOSED`, `NOT_FOUND`, `ALREADY_EXISTS`, `INVALID_ARGUMENT`, `RESOURCE_EXHAUSTED`, `UNRESOLVED`). The kfake sidecar says `ALREADY_EXISTS` for a duplicate rule id, topic or broker id, `NOT_FOUND` for a rule that is not armed (disarming one is no longer a silent success), a topic, broker or partition that does not exist, and `INVALID_ARGUMENT` for a rule or mutation it cannot admit; `ControlErrors.toStatus` marks a kind it does not map instead of sending a plain `INTERNAL`, and a reflection test over `BackendError`'s permitted subclasses fails the build for a kind with no mapping. The backend contract suite requires these refusals of every backend. An admitted run that ends on any of them is an `InfrastructureError` that names the kind (never `Invalid`), and `FaultLifecycle` and the step runner treat `NotFound` on a disarm as the rule being gone. A `ClusterHandle` refuses (with `IllegalStateException`, before sending) a mutation on the same boundary (a topic, or the brokers) as an earlier `Unresolved` one, until the session ends, and refuses one while another is in flight on that boundary (the boundary is reserved for the whole call; independent boundaries stay concurrent). A gRPC `CANCELLED` on a mutating call that the backend did not answer is `Unresolved` (it may have been applied); a `KIND_CANCELLED` the sidecar reports stays `Cancelled`.

### Breaking changes (pre-1.0, ADR-0008)
- `BackendError`, a sealed class, gained permitted subclasses (`NotFound`, `AlreadyExists`, `InvalidArgument`, `ResourceExhausted`, `Unresolved`, `Unrecognised`) and an abstract `kind()`; a consumer that switches on it keeps a fail-closed `else`. Behaviour change in the gRPC adapter: a mutating call (`faults().arm`, `faults().disarm`, `mutations().execute`) that times out, loses its connection or fails inside the backend now throws `BackendError.Unresolved` instead of `Timeout` or `TransportFailure`, and an error kind the adapter does not know is `Unrecognised` (or `Unresolved` on a mutating call), where it was a `TransportFailure`. A backend's `disarm` of a rule that is not armed now throws `NotFound` (the in-process contract and the kfake sidecar), where it silently succeeded.
- `ScenarioEvent.RequestObserved`, `ResponseWritten` and `ConnectionClosed`, and `EventTrace.RequestFilter` and `ResponseFilter`, gained an `Optional<ConnectionId> connection` component. The old canonical signatures remain as secondary constructors, so existing source compiles, but the canonical constructors and record accessors changed shape: **binary compatibility is not preserved, so a consumer compiled against an earlier build must be recompiled**. `EventTrace` is also stricter: a close or response on a different connection than its request's, a connection named for a request that has none, and a connection closed twice are refused.
- Removed `application.port.in.ResetCluster`, a stub that no code implemented and no ADR gave semantics to. A session close is final and a new session is the reset (ADR-0014); fault rules armed through the lifecycle are removed with `FaultLifecycle.disarmAll()`.

### Fixed

- The kfake sidecar no longer keeps a disarmed rule: a long-lived session that armed and disarmed rules matched every request against all of them and never freed them.
