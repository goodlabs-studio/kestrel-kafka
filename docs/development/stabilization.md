# Determinism stabilization and acceptance

## Contract and status

KESTREL controls scenario operations and supported fault/evidence boundaries; it does not control arbitrary client threads, network delivery or Kafka itself. The public Java and remote scenario models share one validator and engine. Controlled execution has explicit run-owned readiness and clock advancement, whereas production transport execution uses system time. See [ADR-0012](../adr/0012-scenario-runner.md), [ADR-0017](../adr/0017-remote-control-api.md) and [Deterministic tests](test-determinism.md).

The detailed [stabilization ledger](../../verification/determinism/README.md) is authoritative for checkpoints, decisions, verification and remaining audit findings. The owner verified ordinary builds through AB1.1; the A2.1 nested pinned-consumer acceptance also passed on Windows, though its outer build summary was not captured. The finalization candidate described here is not yet owner verified. Earlier green builds do not certify later source changes. Candidate ADR amendments still require review.

| Boundary | Current implementation and residual limit |
| --- | --- |
| Scenario definition | Explicit start/await and prepared observations; cooperative checkpoints for late arming; quiescent mutations unless intentionally active; WAIT_ALL; bounded expanded definitions. External quiescence is a workload claim, not a measured guarantee. |
| Controlled execution | Actor registration and committed park/clock boundary, explicit notification-driven scenario/restoration witness. Native waits and foreign synchronization still have a fallback; no claim of globally deterministic scheduling. |
| Evidence | Atomic recorder decisions, loss and failure cannot be interpreted as absence, terminal snapshots freeze. Closed internal replay is distinct from public subscription admission. |
| Lifecycle | Owned actors join before restoration, late host creations cannot publish after shutdown seal, failed releases retain ownership; uncooperative calls cannot be forcibly stopped. |
| External and backend audit | F-CONN-1/#301 remains open; no verified root cause or fix. Full kfake request/hold/response semantic audit, asynchronous evidence/deadline arbitration and repository-wide audit remain incomplete. |
| Conformance | The retained [fidelity catalogue](../conformance/fidelity-catalogue.tsv) is the scope of historical real-Kafka claims; current acceptance is a separate run. |

## Acceptance campaign

Review the candidate diff, stage it (including any newly generated source), run `git diff --cached --check`, and create a **local** candidate commit. A pin describes a committed revision, not a dirty tree. Have Java 17, pinned Go, Docker, Python, Git and the documentation toolchain prerequisites available. Fetch `origin/main` for the documentation schema comparison. See [runbook](runbook.md) for platform-specific options.

From the checkout in Bash, choose a new log directory outside the repository:

```bash
bash verification/determinism/accept.sh ../kestrel-acceptance-logs
```

On Windows Git Bash, supply the documented executable path (adjust for your installation):

```bash
bash verification/determinism/accept.sh ../kestrel-acceptance-logs \
  '-Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe'
```

The script stops on failure and writes `result.txt`, `environment.log`, `completed.txt` and a log per stage. It runs:

1. One fresh ordinary build (including native Java and Go contracts and deliberate-flaw matrix).
2. The strict documentation build, including executable snippets, Javadoc, Buf lint and compatibility, and site verification.
3. Distribution and pinned-consumer acceptance of the committed revision.
4. Java and remote Go real-Kafka conformance, independently of the ordinary suite.
5. Build-lifecycle and retry-classification controls and existing sidecar negative controls.
6. 100 fresh executions of the dependency-free behavioral probe suite (compiled once; each execution starts new JVMs). The native controlled tests also run during each ordinary build.
7. 19 further fresh ordinary builds, alternating serial and parallel Gradle task scheduling, for 20 total.

These are empirical repetition targets, not proof of all interleavings. The 100-run target applies to the explicitly enumerated standalone probe groups, not every repository test. The campaign does not vary hardware or OS; additional environments require their own evidence. For a reduced diagnostic campaign set `KESTREL_CONTROLLED_RUNS` and `KESTREL_FULL_RUNS` to positive counts. A reduced run is not full acceptance. No retry may mask a failed run, and no dirty pin or skipped Docker stage is accepted.

The script does not merge, tag or publish. A passing campaign alone does not close the semantic audit or F-CONN-1/#301. Record the exact revision, complete logs, remaining known defects and review decisions in the ledger before declaring stabilization complete.
