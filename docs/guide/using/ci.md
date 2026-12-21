---
description: Run KESTREL experiments reliably in continuous integration: pin the distribution, share hosts, isolate scenarios, bound concurrency and keep failure evidence.
---

# Run KESTREL in CI

KESTREL experiments are ordinary tests with an extra process behind them. The practices below keep them reproducible and make failures diagnosable. They add no new infrastructure to your pipeline. Performance numbers and how to measure them are in [running many scenarios efficiently](efficient-hosts.md); this page does not repeat them or make claims beyond them.

## Pin the distribution

* Record the **version and the archive's SHA-256** in your repository, changed together in one reviewed change. The pin is the bytes; a moving tag or a `-SNAPSHOT` is not a pin.
* Consume it in CI with `kestrel-pin.sh`, exactly as in [Install KESTREL](../getting-started/install.md). The script verifies the archive before anything is used, so a corrupted or substituted download fails the job instead of running.
* Update the pin deliberately. If the new archive fails any check, the update is rejected; nothing falls back to the old one.

## Cache the archive, not the verdict

Cache `kestrel-pinned-<version>.tar.gz` under a key that includes its SHA-256 so that jobs do not download it every time. Run the verification step on every job anyway: it is cheap, and it is what makes a cache safe. Do not cache or reuse a test result across versions of KESTREL, scenario, SUT, client or effective execution configuration.

On Windows runners name Git Bash for the pin script (`-Pkestrel.pin.bash=<path to bash.exe>` in KESTREL's own build) because a WSL `bash` can come first on the `PATH`. Only `linux-amd64` is exercised by KESTREL's CI.

## Reuse one host, isolate every scenario

* Start the remote host (or the Java environment) **once per test process**, not once per scenario. Each scenario still gets a cluster of its own, so scenarios do not see each other's faults, holds or data.
* A host you start for a test is released when the test ends. A host that outlives it releases nothing until it exits, so each test must release what it created and verify that it did. Follow the four rules in [one host serves many scenarios](efficient-hosts.md#one-host-serves-many-scenarios), including failing closed when something cannot be accounted for.
* Name everything a scenario creates uniquely. Keep serial any tests that share state beyond the host.

## Endpoints and ports

Always use the bootstrap servers the cluster reports. Do not hard-code them: the cluster picks its own addresses, so concurrent scenarios cannot collide. For your own fixtures (a proxy under test, containers) allocate ports so that two concurrent scenarios in one process cannot be given the same block.

## Bound concurrency

The host advertises its limits through `GetCapabilities`: a bounded number of runs per host lifetime (`max_runs_per_principal`) and of runs that are not yet terminal (`max_concurrent_runs`). A run beyond the latter is refused as retryable and nothing is queued, so bound your own concurrency below it. A nonterminal run holds a slot and may retain resources, so concurrency is limited by the host's slots and your machine, not only by cores.

## Timeouts

* Give every scenario a deadline. A run that reaches it is `Failed` and never passes.
* Wait for the earliest event or causally complete evidence that establishes the obligation: a checkpoint, a release, a witness. Do not shorten an actual temporal obligation or treat a timeout as evidence of absence. See [efficient execution](efficient-hosts.md#waiting-for-time-is-the-other-cost).
* Set the job's own timeout above the sum of your scenario deadlines, so that the scenario reports its failure instead of the job being killed with no evidence.

## Conformance is not your application verdict

KESTREL's own reference comparisons establish simulator fidelity for recorded configurations; consult [capabilities and fidelity](../concepts/capabilities.md#separate-support-from-fidelity) rather than repeating generic Kafka experiments just to qualify the simulator. Your CI must still run the real implementation under test and its product-specific checks. Keep real-Kafka tests where the simulation is unqualified or the claim depends on actual deployment, storage, replication, performance or wall-clock behavior. Do not treat an unqualified configuration as reproduced.

## Keep the evidence of a failure

When a run fails you need to explain it afterwards. Retain, as CI artifacts:

* the distribution version and SHA-256, the scenario identifier and revision, its parameters, and the backend and Kafka client versions, SUT version and effective timing configuration;
* the failing result: in Java the `ScenarioFailedError` message and `result()`, which carry every assertion with its detail and an evidence summary; remotely the run's terminal outcome and its assertions (see [terminal run evidence](../../design/terminal-run-evidence.md) for what a remote run retains);
* your workload's own logs and reports, kept apart from the evidence.

Redact credentials and sensitive payloads before you upload anything. [Troubleshooting](../troubleshooting.md) gives the order in which to read it.

## Treat anything but `Passed` as a failure

A job that is green because scenarios were skipped has verified nothing. If a suite turns `Unsupported` or `Inapplicable` into explicit aborts for portability, make the number of aborted scenarios visible in the report, and do not call an aborted scenario verified. Application-specific checks of your own harness remain part of the final verdict even when the engine passes.
