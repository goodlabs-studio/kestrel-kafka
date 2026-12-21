# System verification

## Implementation and verification boundaries

KESTREL controls scenario operations and supported fault/evidence boundaries; it does not control arbitrary client threads, network delivery or Kafka itself. The public Java and remote scenario models share one validator and engine. Controlled execution has explicit run-owned readiness and clock advancement, whereas production transport execution uses system time. See [ADR-0012](../adr/0012-scenario-runner.md), [ADR-0017](../adr/0017-remote-control-api.md) and [Deterministic tests](test-determinism.md).

The following describes the implemented contracts, including the refinements accepted in the #316 alpha.3 review. Verification is not a substitute for decision review or a proof of untested guarantees.

| Boundary | Behaviour and limit |
| --- | --- |
| Scenario definition | Explicit start/await and prepared observations; cooperative checkpoints for late arming; quiescent mutations unless intentionally active; WAIT_ALL; bounded expanded definitions. External quiescence is a workload claim, not a measured guarantee. |
| Controlled execution | Actor registration and committed park/clock boundary, notification-driven engine waits and restoration demonstrated in a controlled scenario. Native waits and foreign synchronization still have a fallback; no claim of globally deterministic scheduling. |
| Evidence | Atomic recorder decisions, loss and failure cannot be interpreted as absence, terminal snapshots freeze. Closed internal replay is distinct from public subscription admission. |
| Lifecycle | Restoration requires termination of owned work actors; late host creations cannot publish after shutdown seal, failed releases retain ownership; uncooperative calls cannot be forcibly stopped. |
| Conformance | The [fidelity catalogue](../conformance/fidelity-catalogue.tsv) bounds real-Kafka claims by scenario, variant, versions and configuration; rerun conformance for the revision under review. |

## Distinct qualification responsibilities

The campaign verifies KESTREL itself, including a separate real-Kafka reference stage. Consumer tests exercise the actual downstream implementation and its product-specific obligations. Neither a passing downstream suite nor a fast ordinary build qualifies Kafka fidelity. See [development method](../policy/DEVELOPMENT_METHOD.md#performance-and-verification-obligations). When an acceleration mechanism is proposed, qualify its semantic equivalence and effective timing configuration separately under the [design direction](../design/accelerated-scenario-execution.md); the current campaign does not demonstrate product-level virtual time.

## Acceptance campaign

Review the candidate diff, stage it (including any newly generated source), run `git diff --cached --check`, and create a **local** candidate commit. A pin describes a committed revision, not a dirty tree. Have Java 17, pinned Go, Docker, Python, Git and the documentation toolchain prerequisites available. Fetch `origin/main` for the documentation schema comparison. See [runbook](runbook.md) for platform-specific options.

From the checkout in Bash, choose a new log directory outside the repository. On Windows prefer a short external path with an existing parent, particularly for the separate reproducibility gate:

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
6. One execution of the four standalone probe groups not directly invoked by native JUnit. The five shared groups already run in the ordinary build.

Each distinct verification gate runs once. Repetition is an investigation technique for a specific race, stress or environment concern, not a blanket acceptance requirement. For dependency-free verification, `bash verification/determinism/run-probes.sh .` still runs all nine probe groups; an optional output directory and positive repeat count support deliberate repeated execution. For a suspected native test race, use the relevant Gradle test selector with fresh verification rather than repeating the entire build. The old `KESTREL_CONTROLLED_RUNS` and `KESTREL_FULL_RUNS` campaign overrides are no longer supported.

No retry may mask a failed run, and no dirty pin or skipped Docker stage is accepted. This campaign does not vary hardware or OS; additional environments require their own evidence.

The script does not merge, tag or publish. Keep the checkout and its revision unchanged throughout the campaign; use a separate worktree for concurrent development. A passing campaign does not establish formal ADR acceptance, resolve known correctness findings, or prove untested behaviour. Record the exact revision, complete logs, disposition of known defects and review decisions in the associated issue or PR.

## Product acceptance

Treat the README's advertised behaviour as a release review checklist, not a claim that every backend or client is interchangeable. The existing campaign is the consolidated KESTREL gate. Review these outcomes within its logs rather than duplicating the tests.

| Claim | Executable acceptance |
| --- | --- |
| Causal, repeatable fault placement and lifecycle | Causality, controlled execution, cancellation and deliberate-flaw controls in the ordinary build and the determinism probes. |
| Evidence-backed verdict | Domain oracle controls, typed evidence and loss/attribution host contracts; externally authored recipe's wrong-record control. |
| Extensible scenario library | Built-in catalogue contracts plus the consumer-owned [portable recipe](../guide/recipes/portable-scenarios.md), including typed fragment expansion, Java gRPC and the independently packaged Go consumer. |
| Explicit capabilities and backend portability | Unsupported-capability contracts and the same external recipe run with both kfake and the managed real-Kafka target in the campaign. |
| Flexible API | Packaged Java/JUnit, remote imperative and declarative conformance, and the independently packaged Go consumer. |

For final candidate qualification, run the separate [archive byte-reproducibility gate](pinned-consumption.md#qualifying-archive-reproducibility) once at the same committed revision. Its synthetic controls verify the gate, not the product archive. Retain the archive and exact hashes for downstream testing.

For a distribution intended for adoption by a downstream consumer, also qualify the consumer's ordinary test identity using the exact matching bindings and pinned distribution, check the retained evidence, proxy cleanup and suite result artifact, then run the applicable normal regression and reproducibility gates on the final committed candidate. An isolated direct/proxy example is not a substitute for ordinary-suite adoption. Do not mark an unresolved defect as resolved by an unrelated green test.
