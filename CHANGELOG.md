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

- Connection identity (#120, ADR-0006 section 6): an opaque, session-scoped `ConnectionId` on `RequestObserved`, `ResponseWritten` and `ConnectionClosed`, with the capabilities `observation.field.{request-observed,response-written,connection-closed}.connection`, an optional `connection_id` on the control protocol (additive to version 1) and a three-valued `EventTrace` filter.
- The fault lifecycle (#68): `FaultLifecycle` and `FaultHandle` (`ClusterHandle.faultLifecycle()`) with hit counts, a bounded wait that is safe against the event preceding the call (`FaultWait`), `FaultLifecycle.disarmAll()` and `disarm` that leave nothing armed through the lifecycle (the ledger knows only rules armed through it, not rules armed through the raw port); an arm that throws is treated as effect-unknown (disarmed by its own id, or kept reported as potentially residual); `StepScenarioRunner` restores every rule a run armed, including one whose arm call threw, however the run ends, within a bounded cleanup time.
- A fault the scenario arms is judged on the complete trace (ADR-0004, ADR-0012): never matched is `Invalid`, matched but not executed is `InfrastructureError`.
- A scenario that arms a rule after a `WaitFor` for a request the rule can select is `Invalid` (#13).

### Breaking changes (pre-1.0, ADR-0008)
- `ScenarioEvent.RequestObserved`, `ResponseWritten` and `ConnectionClosed`, and `EventTrace.RequestFilter` and `ResponseFilter`, gained an `Optional<ConnectionId> connection` component. The old canonical signatures remain as secondary constructors, so existing source compiles, but the canonical constructors and record accessors changed shape: **binary compatibility is not preserved, so a consumer compiled against an earlier build must be recompiled**. `EventTrace` is also stricter: a close or response on a different connection than its request's, a connection named for a request that has none, and a connection closed twice are refused.
- Removed `application.port.in.ResetCluster`, a stub that no code implemented and no ADR gave semantics to. A session close is final and a new session is the reset (ADR-0014); fault rules armed through the lifecycle are removed with `FaultLifecycle.disarmAll()`.

### Fixed

- The kfake sidecar no longer keeps a disarmed rule: a long-lived session that armed and disarmed rules matched every request against all of them and never freed them.
