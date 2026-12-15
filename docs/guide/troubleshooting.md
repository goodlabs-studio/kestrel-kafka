---
description: Diagnose a KESTREL run by symptom, read a passing and a failing result, and report an issue with the evidence a maintainer needs.
---

# Troubleshooting and reading results

Start with the outcome, then the evidence behind it. The outcome says what kind of problem you have; the evidence says where.

## Investigate in this order

1. **Configuration identity.** Which distribution version, scenario revision, parameters, backend and Kafka client did the run use? A result means nothing without them.
2. **Admission.** Was the run accepted? `Unsupported`, `Inapplicable` and `Invalid` are decided before or at the start, and nothing was proven.
3. **Provisioning.** Did the cluster open, and did your client reach its bootstrap servers?
4. **Terminal outcome.** `Passed`, `Failed`, `Cancelled` or `InfrastructureError`: see [outcomes](concepts/outcomes.md).
5. **Behavioral evidence.** Which assertions held, and which did not, with their details.
6. **Workload reports.** What your client says happened. These are claims, not independent state.
7. **Independent witnesses.** What the backend's own view of offsets and logs says.
8. **Cleanup.** Whether everything the run created was released.

Only `Passed` establishes that the scenario ran and met its contract. A skipped, unsupported or inapplicable run is not verified behavior.

## A passing result

This is the result of the [lost-acknowledgement experiment](recipes/lost-acknowledgement.md) with a correct idempotent producer. The following illustrates the expected assertion results on a complete trace:

```text
outcome=Passed
  fault-applied:lose-the-first-acknowledgement=1                 passed
  idempotent retry identity for lose-the-first-acknowledgement   passed
  the partition holds one record                                 passed
  exact-log:log                                                  passed
  the application reported that publishing succeeded            passed
  the application acknowledged offset 0                         passed
evidence: trace complete (FaultApplied=1, RuleMatched=1, ...),
          witnesses end-offset and log present
```

Read it from the top: the fault really happened, the retry reused the original identity, and independent witnesses agree on the end state. The last two assertions concern what the application reports, not independent proof of what the broker stored.

## A failing result

This illustrates the expected failure message (abridged at `[...]`) when an application resends the record from a *new* producer after the first send fails. The application reports success:

```text
scenario 'produce-recovers-from-a-lost-acknowledgement' failed (ASSERTION_FAILED): assertions failed: [...]
assertions:
  held:   fault-applied:lose-the-first-acknowledgement=1
  FAILED: idempotent retry identity for lose-the-first-acknowledgement (retry did not preserve the original batch identity)
  FAILED: the partition holds one record (1 invariant(s) violated: [the end of orders-0 is 2, not exactly 1])
  FAILED: exact-log:log (ordered record contents or log boundaries differ from expectation)
  held:   the application reported that publishing succeeded
  FAILED: the application acknowledged offset 0 (expected acknowledged offset 0, got 1)
```

The fault was applied, so the experiment was valid. The client's claim held, but the independent evidence shows two records, so the verdict is `Failed`. If the fault-applied assertion had also failed, or the run had been `Invalid`, the experiment itself would be in question: see [the fault never matches](#the-fault-never-matches).

## By symptom

### KESTREL does not resolve or start

| Symptom | Likely cause and next step |
|---|---|
| The pin script says the archive "does not match the pin" | The archive differs from the SHA-256 you recorded. Re-download and compare against `SHA256SUMS`; do not edit the pin to match. |
| "needs Java 17 or newer, found Java N", or no Java | The script uses `JAVA_HOME` if it is set and never substitutes another Java. Fix `JAVA_HOME` or the `PATH`. |
| "no sidecar for platform X in this pin" | The archive does not cover your OS and architecture. `KESTREL_PIN_PLATFORM` overrides detection; see [pinned consumption](../development/pinned-consumption.md). |
| `kestrel.staging is not set` / `kestrel.version is not set` | Pass both Gradle properties, as in the [Java quickstart](getting-started/java.md#8-run-the-native-scenario-tests). |
| A KESTREL artifact cannot be resolved | The group resolves only from the pin's `repo`. Check that the pin was consumed and the version matches. |
| An infrastructure failure naming `kestrel-kfake`, or "negotiating the control protocol failed" | The backend executable is missing or incompatible. This is reported as an infrastructure failure, never as a skip. Check that the sidecar artifact of your platform is declared. |
| On Windows, the pin script fails to run | A WSL `bash` can come first on the `PATH`. Name Git Bash explicitly. |

### My client cannot reach the cluster

Use the bootstrap servers the cluster reports, such as `BootstrapEndpoints.asBootstrapServers()`, not a fixed address. A client that dials anything else is not talking to the isolated cluster, and no fault will ever match. For the real-Kafka backend, also see [Running against real Apache Kafka](real-kafka-backend.md): a bootstrap that is the interposer's own endpoint is refused, and the managed provisioner needs a Docker daemon.

### The scenario is rejected

| Outcome | Meaning | What to do |
|---|---|---|
| `Unsupported` | The backend lacks a capability the scenario needs. Nothing was weakened or substituted. | Read the message: it names the capability. See [capabilities](concepts/capabilities.md) and [unsupported capabilities](recipes/unsupported-capabilities.md). Choose a different target or experiment; do not remove the fault. |
| `Inapplicable` | The Kafka release you target does not have the behavior. | Check the `KafkaTarget` and the scenario's applicability. |
| `Invalid` | The scenario is mis-defined, for example no assertions, a rule armed after the wait for the request it selects, or an assertion that cannot decide on the evidence. Never skippable. | Fix the definition. An `Invalid` that says an assertion *cannot decide on the evidence* means the trace was not attributable; see [the evidence is incomplete](#the-evidence-is-incomplete). |

A remote definition is refused `INVALID_ARGUMENT` by `ValidateScenario` or `CreateRun` before any run exists, and an unknown `schema_version` is refused `UNSUPPORTED`.

### The fault never matches

KESTREL does not let an unexercised fault pass. When a rule was armed and never matched a request by the end of the complete trace, the outcome is `Invalid`, not a pass and not a failed assertion, with a message of the form `rule <id> was armed and never matched a request by the end of the complete trace (N events): the run did not exercise the fault, so its assertions say nothing about how the application recovers from it`. Likely causes:

* The selector's API, topic, partition or occurrence does not match what the client sent. Inspect the recorded request events for that API and compare.
* The occurrence counted something unexpected, for example another producer, or a metadata or discovery request. Check the occurrence scope.
* The client used a different cluster or topic than the one selected.

A rule that matched but was not applied as declared is a different problem. Also include a fault-applied assertion, which fails with a detail such as `rule <id> was applied 0 time(s), not 1`, so that the experiment states how often the fault must happen.

### The harness is out of phase order

When you drive a catalogue definition's workload yourself, the definition declares checkpoints in order, and you must arrive at each one, and wait for its resume, before sending the traffic of the next phase. A harness that sends a record before it has arrived at the first checkpoint surfaces as a surprising state invariant, for example `the end of orders-0 is 1, not exactly 0`, not as a phase-order error. If an end-offset or exact-log assertion fails at the very first witness, compare the order of your sends and arrivals with the definition's phase table, as in [use the scenario catalogue](using/catalogue.md#discover-bind-and-run-from-java).

### The evidence is incomplete

* **`Invalid`: "cannot decide on the evidence".** An assertion could not attribute a request to the selected partition, for example a Produce that spans several partitions, or the producer identity or acks could not be read. Isolate the experiment: one partition, one writer.
* **`InfrastructureError`.** KESTREL could not produce trustworthy evidence: lost events, a workload that threw, or a backend contract violation. This is not a failure of the behavior under test. The result is never reported as a pass.
* A witness that must be read after the workload is meaningful only once the partition is quiet. Wait for the workload to finish and use the documented checkpoints.

### Timeouts

A run that reaches its deadline is `Failed` and never passes, including an operation that completes exactly at the deadline. Workload, checkpoint and hold waits should be bounded by an event, with a timeout that only a broken run reaches. If a healthy run is slow, check the client's own settings (`delivery.timeout.ms`, `request.timeout.ms`) before raising a deadline.

### A failed behavioral assertion

Read the failing assertion's detail. If the fault-applied assertion held, the experiment was valid and the failure is a finding about the system under test. Compare the workload report with the independent witnesses: where they disagree, believe the witness.

### Cleanup and ownership

A host you start for a test is released with the test. A host that outlives the test releases nothing until it exits, so a test must account for what it created and fail itself, not a later test, when it cannot. See the four rules in [running many scenarios efficiently](using/efficient-hosts.md#one-host-serves-many-scenarios). Cleanup failure is never evidence of success.

## Reporting an issue

Use the [bug report form](https://github.com/goodlabs-studio/kestrel-kafka/issues/new?template=bug_report.yml). Include:

* the distribution version and archive SHA-256, your operating system and Java version;
* the backend and its options, and the Kafka client and version;
* the scenario identifier and revision, and its parameters;
* what you expected, the actual outcome, and the failing assertions with their details;
* a minimal reproduction.

**Redact credentials, security secrets and sensitive application payloads** before you post logs or evidence.
