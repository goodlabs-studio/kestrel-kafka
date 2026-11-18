# ORKA integration spike (#118)

Status: **spike findings, first pass** (phases 1 to 3 run; the findings below say what was measured and what is inferred).
Date: 2026-11-17. Tracking epic: #53. Not a supported interface (that is #54) and not production code.

## What the spike does and does not show

The architecture demonstrated is **Option A**: the existing Go harness (Docker, Consul, the ORKA proxy, test clients and ORKA-specific assertions) stays Go, and a small, temporary Java fixture operates KESTREL through its public API. Kafka traffic takes a separate path: Go client, ORKA proxy, KESTREL-managed kfake broker. There is **one** Kafka simulator (KESTREL), no rewrite of ORKA in Java and no second implementation of KESTREL.

The intended long-term architecture is **Option B** (#54): the fixture's ad-hoc stdio protocol is replaced by a supported, versioned interface through which a test in any language controls Java-hosted KESTREL. This spike shows the language and process boundary is feasible; it has **not** established that production-ready integration.

## What was built

All spike code lives in the ORKA repository (`goodlabs-studio/orka-lite-protocol-tests`, branch `spike/kestrel-118-integration`, draft PR goodlabs-studio/orka-lite-protocol-tests#34), as decided in #118. KESTREL production code was **not changed**.

| Piece | Where | Role |
|---|---|---|
| Java fixture | `java/kestrel-spike/` | Owns the KESTREL cluster through the public API only (`BackendRegistry`, `KestrelBootstrap.openCluster`, `ClusterHandle`). One stdio line protocol: `ensure-topic`, `arm`, `await-fired`, `trace`, `quit`; one JSON line out per command. |
| Go spike | `spike/kestrel/` (build tag `kestrelspike`, so excluded from every normal build, test and coverage run) | Go keeps the Docker network, Consul, the ORKA proxy container, the Kafka clients and the assertions. It does **not** use or modify `harness.Setup`: the harness holds a concrete `*fakekafka.Broker` and has no backend seam (finding 9). |

The fixture is disposable and is not a general remote interface.

## Environment and provenance

- Windows 11, Docker Desktop (server 29.9.3), Go 1.26.7, Java 17.0.6, Maven 3.9.8.
- KESTREL artifacts: the existing local staging repository (`build/staging-repo`, version `0.1.0-20261117.181800-1`, produced earlier the same day by `:kestrel-dist:verifyDistribution` from a tree at `1614bb6`; the spike did not rebuild it and did not re-verify that provenance). No Maven Central, no Go toolchain for the sidecar, no publication. SHA-256 of what the fixture resolved:
  - `kestrel-core-0.1.0-SNAPSHOT.jar` `f118c74b...4824bc`
  - `kestrel-backend-kfake-0.1.0-SNAPSHOT.jar` `4748833f...606fb5`
  - `kestrel-backend-kfake-sidecar-0.1.0-SNAPSHOT-windows-amd64.jar` `d8e0f50e...b287c0`
- ORKA proxy: `orka-lite:ci-candidate` (image id `sha256:e621d513...49ff`); `orka-lite:local`, the harness default, was not present, so `ORKA_PROXY_IMAGE` was set. Consul `hashicorp/consul:1.19.2`.
- **Windows/amd64 was exercised** (the sidecar jar for it is staged but KESTREL's own CI runs only `linux-amd64`); this is evidence that it works on this machine, not a support claim.

## Results

15 of 15 spike test executions passed (5 repetitions of the three tests, 8 to 11 s each), then 3 more repetitions of Phase 2 after a final parity step was added. After the repetitions: no leftover containers, no leftover networks, no `kestrel-kfake` process, no `SpikeFixture` JVM.

| Phase | Result |
|---|---|
| 1. Infrastructure | **Pass.** An ordinary Kafka client produced and consumed through the Docker-hosted ORKA proxy against a KESTREL backend started by the Java fixture. KESTREL's endpoint was reachable from the Docker network. |
| 2. Fault execution | **Pass.** The experimental after-apply Produce response loss matched the intended request, applied it, suppressed its response and closed the connection (trace below). The client's idempotent producer recovered; the log holds the record once. |
| 3. Parity | **Partial**, with explicit gaps (table below). |
| Negative control | **Pass.** With nothing armed, the same workload shows no `FaultApplied` and no retry. |

Observed trace for the lost request (event order as KESTREL reported it; producer id elided):

```text
RuleArmed
RequestObserved  req-28  Produce  pid=P epoch=0 base sequence 1   (the lost attempt)
RuleMatched      req-28
FaultApplied     req-28  phase AFTER_APPLY_BEFORE_RESPONSE, action disconnect
ConnectionClosed         reason FAULT  (requestId req-28)
                         ... no ResponseWritten for req-28 ...
RequestObserved  req-30  Produce  pid=P epoch=0 base sequence 1   (the retry; same identity)
ResponseWritten  req-30
```

## Comparison with `TestIdempotentRetryAfterUpstreamResponseLossIsExactlyOnce`

| Legacy assertion | Spike | Status |
|---|---|---|
| High watermark is 1 before the fault | Latest offset by Kafka `ListOffsets` straight at KESTREL (data plane) | **Retained by a different mechanism.** Not the legacy one (kfake internals); KESTREL offers no state inspection (`state.inspection` is never advertised). |
| The wire fault fired and `Hits() == 1` | Exactly one `FaultApplied` (`await-fired` polls the observation stream) | **Retained.** No wait handle exists; the fixture polls events (#68). |
| The fault is a response lost after the append, with the connection closed | `FaultApplied` phase `AFTER_APPLY_BEFORE_RESPONSE`, `ConnectionClosed(FAULT)`, no `ResponseWritten` for that request, and the record is in the log | **Retained, and stronger on the event side.** |
| At least two Produce attempts with the same producer id, epoch and base sequence (`SameBatchIdentity`) | Same three values on the lost attempt and the retry, from `RequestObserved.producer().batches()`; the lost attempt is the faulted request | **Retained.** Evidence input only; the ORKA oracle was not run (see "not run"). |
| `acks=-1` reached the backend unchanged | **Not observable**: `acks` is not a field of `RequestObserved` and `RequestSelector` cannot match on it | **Gap (#62 / #61 follow-up).** Not weakened silently: the spike has no acks assertion. |
| High watermark is 2: exactly one durable copy | `ListOffsets` at KESTREL returns 2 | **Retained by a different mechanism.** |
| Reading the partition through the proxy gives `before, ambiguous` | Same, read through the proxy | **Retained.** |
| The same client continues: `before, ambiguous, after` | Same, high watermark 3 and a read through the proxy | **Retained.** |
| `resetBetweenScenarios`, the harness `GuardScenario` and `BoundaryResidue` | Not run | **Not covered by the spike.** These are ORKA concepts and stay in ORKA; their inputs (`Fake.Residual()`, the armed-rule state, the ORKA trace) have no KESTREL source yet. A KESTREL rule fires once and the session ends with the fixture, so cross-scenario residue was not exercised. |
| The ORKA trace (`h.Trace`) carries proxy and harness events beside broker events | Not adapted | **Not covered.** Only KESTREL's broker-side events were read. Separating generic broker observations from ORKA integration information, as decided, is still to do. |

The spike's passing is therefore **not** full behavioural parity, as agreed: it is a working integration boundary plus the list above.

## Answers to the nine questions

1. **Can the Docker-reachability probe run before KESTREL starts?** Yes, with the existing trick: a throwaway `0.0.0.0` listener holds a port while a container on the Docker network probes it (`ResolveBrokerAdvertiseHost`), then the port is handed to KESTREL (`BrokerEndpoints.advertising("0.0.0.0", host).pinnedAt(port)`). The window between releasing the listener and KESTREL binding is a race that did not bite in 18 runs. Reachability of KESTREL itself was **also** verified after it started and before ORKA started, which is the check that counts. Measured: the resolved advertise host on this machine was `192.168.65.254`, the Docker Desktop host gateway.
2. **Identical producer id, epoch and base sequence on the retry?** Yes, observed through KESTREL (`RequestObserved` with the producer identity, #61). Compared with the legacy oracle: the comparison logic is equivalent; the legacy oracle itself was not executed on this data.
3. **Is Produce `acks` observable?** No (measured by absence and confirmed by reading the sources: only the Go transport reads `acks`). If the test needs `acks=-1` asserted, it is a new typed observation field (same shape as the #61 fields) or a requirement on #62.
4. **Is a read-back consumer an acceptable substitute for the high-watermark assertion?** A consumer read-back alone is not (it cannot show a hidden duplicate beyond what it reads). A Kafka `ListOffsets(latest)` against KESTREL is a faithful *log-end-offset* check over the data plane and the spike uses it **next to** the read-back; it does not replace physical-log inspection in general (it says nothing about batch contents or producer state), so #62 stays needed for those.
5. **What replaces the Go trace and `BoundaryResidue`?** Nothing wholesale. `BoundaryResidue` is not a KESTREL concept. KESTREL supplies broker-side events (above); ORKA's trace needs an ORKA-side adapter that merges them with proxy and harness events. Not built in the spike.
6. **Fault-fired synchronisation?** The fixture polled the observation stream for `FaultApplied` (bounded by a timeout). It worked but KESTREL has no wait handle. A bounded `await` (fault fired / event matching) is required for non-JVM consumers (#68, #54).
7. **How does Go learn the outcome and evidence?** Through the fixture's line protocol: `trace` returns all events as JSON with typed fields for the events used (request id, API, partitions, producer id and epoch, batches with base sequence, phase and action, close reason). `ready` returns the bootstrap and the capability set. See the requirements for #54.
8. **Process lifecycle?** The fixture starts the packaged sidecar (checksum-verified by the launcher, no Go needed), prints `ready` when the cluster is open, and shuts down on `quit` or when stdin closes. 18 runs left no leaked processes, containers or networks. The sidecar exits through `--exit-on-stdin-eof` (ADR-0014). The orphan case (fixture killed hard) was not exercised.
9. **What is missing for no-weaker-than-legacy?** The gap table above: `acks`, the ORKA trace and residue adapter, and cross-scenario reset semantics.

## Findings that bear on other issues

1. **One advertised host serves one vantage point (#83, #54).** The advertised address that the proxy container needs (`192.168.65.254`) did **not** route from the Windows host process (dial timeout), although the listener binds `0.0.0.0`. A host-side client (here the log-end-offset check) had to remap the dial to loopback. This is the same hazard ORKA already documents for its own broker. A supported interface needs either a documented model for several vantage points or a way to report both addresses (`BootstrapEndpoints` reports one list today).
2. **Connection identity (#120) was not needed** for this test: request identity alone correlated the lost attempt, the fault, the close and the retry, because `ConnectionClosed` carries the request id of the faulted request. #120 stays P1. Note that the trace also contains a `ConnectionClosed(PEER)` with no request id (most likely the spike's own post-start reachability probe connecting and closing; not confirmed, which is itself the point): such events cannot be attributed to a client without connection identity.
3. **Fault-fired synchronisation (#68)** is needed (question 6).
4. **Applied evidence (#62, #119):** the events were sufficient to prove the fault applied and its response was suppressed; the *applied* operation (the append) was proven by log state read over the data plane, not by an event or witness. This matches the decision that applied evidence needs both events and state witnesses.
5. **Capability ids** the spike required: `fault.after-apply-before-response.disconnect.api-0`, `fault.arming`, `observation.events`, `observation.field.request-observed.producer-identity`. The fixture declared them as requirements at open, so a backend missing one would have been `Unsupported` before provisioning.
6. **No KESTREL limitation blocked the spike**, so no minimal reproducer is needed.
7. **State inspection is unavailable through `ClusterHandle`** (no `state()` accessor) and the gRPC adapter never advertises it. This is a known limit, restated here with evidence.
8. **Docker preflight and ready ordering (#118 Q1/Q8)** held in 18 runs. The pre-start probe depends on the busybox image being present.
9. **The ORKA harness has no backend seam** (`Harness.Fake` is a concrete `*fakekafka.Broker`, used throughout), so a shadow test of the existing reference test needs either a narrow seam in ORKA or a parallel topology like this spike's. That is an ORKA-side decision for the migration, not a KESTREL one.

## Requirements this implies for #54 (the supported interface)

- **Open with explicit endpoints** (bind host, advertised host, base port) and **report the data-plane endpoint(s) back**, ideally with the vantage-point question answered (finding 1).
- **Typed, structured events for a non-JVM consumer**: request id, API key, partitions, producer id, epoch and per-batch base sequence, rule and fault events, response written, connection closed with its request id. Absent must stay absent (the spike's tolerant JSON parsing relied on it).
- **A bounded wait for an event or a fault having fired**, not a polling loop in the consumer (#68).
- **Arm a rule and learn that it is armed** (the fixture returned after the backend acknowledged), with the rule's occurrence semantics documented (counting starts when armed; fires once per scope).
- **Create a topic at runtime** (used) and optionally in the open request.
- **Lifecycle contract**: ready signal, shutdown on request and on owner exit, no orphan sidecar. The existing `--exit-on-stdin-eof` model carried over.
- **Capability negotiation on open**, so a missing capability is a typed outcome before anything starts.
- **Loopback-only control plane**; only the data plane reachable from Docker. (Not measured by the spike: that the control plane stayed loopback is by KESTREL's design (ADR-0014, loopback-only launcher), not verified here. What the spike did establish is that the data plane was bound on `0.0.0.0`, which Docker reachability required here; that also exposes it beyond Docker on the local network, so a supported interface should state this and allow a narrower bind where possible.)

## Requirements this implies for the capability issues

- **#62:** typed `acks` on Produce observation, or an explicit decision that it is not needed; log-end-offset and batch-content witnesses (the spike substituted `ListOffsets` for the first only).
- **#68:** bounded fault-fired / event wait.
- **#119:** the event sequence above is the applied-evidence baseline for an after-apply response-loss fault; `ConnectionClosed` already carries the faulted request id.
- **#56, #58, #60:** nothing in the spike contradicts them; the spike exercised only the one existing fault.

## Not done / open

- The ORKA oracle (`opsoracle.SameBatchIdentity`), trace adapter, `BoundaryResidue` and the harness reset were not run against KESTREL data.
- The orphan case (fixture killed hard), a second client, several brokers and other platforms were not exercised.
- The spike did not reconcile the six existing shadow tests; per the decision, that does not block this work.
