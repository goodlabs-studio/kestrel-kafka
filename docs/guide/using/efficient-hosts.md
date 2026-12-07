# Run many scenarios efficiently

A suite of hundreds of scenarios is cheap or expensive depending on what it starts per scenario. The simulator is not the cost: a cluster of a running host takes milliseconds. The cost is the process around it, and every part of a run that waits for time instead of for an event. This page says what each piece costs, what a consumer may share and what it must account for when it does, how to run scenarios concurrently, and which numbers a consumer can hold itself to.

## What costs what

The figures are from one 32-core Windows workstation with Java 17 and the 0.1.0-alpha.4 distribution: the cold host is the mean of five runs and a warm session the mean of 200, each measured once; the managed and the direct workload are the mean of 30 iterations, repeated three times, with the three results of each within 2 % of each other. They come from the benchmarks in [Measure it yourself](#measure-it-yourself). A slower machine, a busier one or another operating system changes them, the host start most; the ratios between the rows are what to carry over.

| What | Cost | Paid |
| --- | --- | --- |
| Launch the host JVM until it announces its address | 373 ms | once per host |
| The first cluster of a host (starts the one sidecar process) | 364 ms | once per host |
| Shut the host down cleanly (the sidecar goes with it) | 524 ms | once per host |
| Every further cluster on that host: create, then finish | 6.3 ms, 1.6 ms | per scenario |
| The same, around a 500-record workload (finish returns the evidence of every request) | 8.5 ms, 6.4 ms | per scenario |
| The same cluster created and closed directly in process, no host | 0.07 ms (0.29 ms with KESTREL's transport and recorder) | the floor |
| 500 records of 100 bytes produced with acks=all, then read back, through a managed cluster | 12.8 ms + 1.65 ms | per scenario |
| The same 500 records, a cluster created directly | 12.4 ms + 1.65 ms | the floor |

A host that is started for every scenario therefore pays about 1.3 s of start, first cluster and exit that a host serving the scenario would not (a cold host, whole: 1,288 ms), against 8 ms for a cluster on a host that is up: a factor of about 160. The managed cluster's *workload* is the direct one's, to within the 3.5 % the produce differs by (12.8 ms against 12.4 ms) and the nothing the read differs by: the data plane is the same kfake cluster. What a managed cluster adds is its own work, about 15 ms per scenario to open it and to finish it with its evidence.

From one consumer, the host sustains about 128 clusters a second (open and finish), 255 from two consumers at once and 397 from four.

## One host serves many scenarios

A backend process belongs to the registry, not to a session ([ADR-0016](../../adr/0016-resource-model.md)): the host's one sidecar keeps serving after a session ends, and every session or run has a cluster of its own. Two concurrent clients of one host, each with its own cluster, do not see each other's rules, holds or data (contract row C73). So one process may start its host once and let all of its scenarios, concurrent or not, open their clusters on it. This is the host's ordinary child mode, one principal, loopback: it is not the multi-tenant or non-loopback hosting that [ADR-0017](../../adr/0017-remote-control-api.md) defers.

Sharing moves one responsibility to you. A host that you start for a test is released with the test: whatever the test left behind goes when the host exits, including a run whose creation answer was lost. A host that outlives the test releases nothing until it exits, so a test must account for what it created and fail itself, not a later test and not the end of the run, when it cannot. The conformance suite of this repository does exactly that (`kestrel-tests/remote-go/conformance/shared_host_test.go`, the reference to follow), and a consumer needs the same four rules:

1. **Record before you send.** Note the idempotency key of a creation before the call, so that a call whose answer is lost is still one you made.
2. **Reconcile a lost answer by asking** (`Operations.Get` by the creation scope): *succeeded* means a resource exists and must be released, *failed* means nothing was created, and *pending* or *unresolved* mean you do not know yet. Wait for pending; never read "unknown" as "nothing". *Not found* is **not** proof that nothing will be created: the host admits a creation in one step and records it in that step, so a lookup that finds no record says only that the creation has not been admitted *yet*, and the call whose answer you lost may still be in flight. Settle it the way the contract retries: send the same key and the same request again. The host returns the one run of that key, whichever of the two calls was admitted first, and you release it; if the repeat is refused or fails, you still do not know, so go to rule 4.
3. **Release and verify.** Close the session or cancel the run, then always ask again, whatever the release answered: a run that is not terminal, or a session that still answers, is a failure of this test. Cancelling a run waits a bounded time for it to end and then returns its state as it stands, so a run that is still going after the cancel is read again until your own bound, not at once and not once.
4. **Fail closed.** If something cannot be accounted for, retire the host: every test that would use it afterwards, and the run as a whole, must fail, naming the first reason.

Three limits of the host bound how far one host can go, and all are advertised by `GetCapabilities`:

- **At most 1,000 runs per host lifetime** (`max_runs_per_principal`). Runs are never evicted ([ADR-0017](../../adr/0017-remote-control-api.md), run expiry is deferred), so a process that creates more runs than that must start a further host, or start the host with a higher `--max-runs`.
- **At most 64 MiB of retained terminal evidence** (`max_retained_run_evidence_bytes`), of at most 4 MiB for one run. A run that asks for its evidence to be retained reserves a share when it is created and holds its actual size once it ends; a creation that would overrun the total is refused (`RESOURCE_EXHAUSTED`, nothing created), never silently dropped.
- **At most eight runs that are not yet terminal** (`max_concurrent_runs`). A ninth is refused as retryable and nothing is queued. A consumer that runs scenarios concurrently bounds them itself; the conformance suite gives each of its tests a slot out of four before its first run.

### What a host keeps of the runs that ended

Nothing is evicted, so a host that serves many runs holds a record, and the evidence of those that retained it, for its whole life. That is bounded (a thousand runs, 64 MiB of evidence), and it is small: one host served 200 runs one after another, each producing 50 records and cancelled with its evidence retained, and held **43 KB of live heap per run** after a forced collection (19.7 MB in all at the end, the JVM's baseline included), with an evidence document of 773 bytes a run and 25 ms of wall-clock per run. At that rate the run cap, not memory, is what ends a long-lived host. A consumer with larger runs should measure its own with `BenchmarkLifecycleRetainedRuns`.

## Run scenarios concurrently

Scenarios are isolated by construction, so they may run at the same time on one host: that is the whole point of a cluster of their own. What limits how many is the machine, not KESTREL:

- A scenario spends most of its time *waiting*, for a request it provoked, for a client timeout or for an observation window to close. Waiting costs nothing, so concurrency repays well beyond the number of cores; the conformance suite stops gaining at about 16 concurrent tests on its reference machine, which is far above what a typical consumer fixture (containers, a proxy under test) carries.
- A consumer's own fixture is usually the limit: ports, the container runtime, memory. Allocate ports so that two concurrent scenarios of one process cannot be given the same block, and name everything a scenario creates uniquely.
- Keep serial the tests that share state with each other. Concurrency belongs to the scenarios that share nothing but the host.

## Waiting for time is the other cost

An observation window that runs for its whole length costs its whole length, however early its answer was known. A scenario catalogue is the place to be careful about this: a window of thirty seconds in a recipe is thirty seconds in every consumer's suite, for every run, and concurrency hides it without removing it. Prefer, in order:

1. **A wait for the event** (the value is visible, the hold is released, the checkpoint is reached), bounded by a timeout that a broken run reaches and a healthy one never does.
2. **An independent witness for an absence.** "Nothing else was written" is proven by the backend's own view of the log (a state witness read after the workload), not by a client that kept reading until a timer ran out: a quiet window can only show that nothing arrived *yet*.
3. **A window only where the window is the observation**, for example how long a record stays invisible to a read-committed reader behind an open transaction, and say so in the recipe.

## Hold yourself to these

These are the numbers a consumer of a managed cluster can reasonably be held to. They are ratios and counts, not wall-clock budgets, because wall-clock depends on the machine; the figures above say what to expect on one.

| Criterion | How to check it |
| --- | --- |
| One host process per test binary (or per bounded group of scenarios), not per scenario | the count of host launches of the process after N scenarios is 1 |
| A warm session costs at most one tenth of a cold host (it costs about a hundred and sixtieth here, open and finish together against a whole cold host: 7.9 ms against 1,288 ms), and does not grow with the scenarios that ran before it | `BenchmarkLifecycleWarmSession` against `BenchmarkLifecycleColdHost`, and the same benchmark at a larger `-benchtime` |
| A managed cluster's workload is within 10 % of a direct cluster's | `BenchmarkLifecycleWorkload` (`produce-ms/op`, `consume-ms/op`) against `BenchmarkDirectWorkload` |
| A host keeps a bounded, small amount per ended run (here about 43 KB, and never more than the 64 MiB quota in all) | `BenchmarkLifecycleRetainedRuns` (`retained-heap-KB/run`) |
| Every run a test created is terminal, and every session closed, when the test ends | the release step above, as a failure of that test |
| No scenario waits for time that an event, or a witness, would have settled | the time a scenario spends in its windows, against the time the run needed |

## Measure it yourself

```text
./gradlew :kestrel-tests:remote-go:goBench                      # cold host, warm session, concurrent sessions (1, 2, 4), workload
./gradlew :kestrel-tests:remote-go:goBench -Pkestrel.goBench=Workload -Pkestrel.goBenchtime=10x
./gradlew :kestrel-tests:remote-go:goBench -Pkestrel.goBench=RetainedRuns -Pkestrel.goBenchtime=1x   # one iteration is a host and 200 runs; needs the JDK's jcmd
cd kestrel-backends/kfake && go test ./adapter/cluster -run '^$' -bench Direct -benchtime 10x   # the direct baselines
```

The benchmarks print what they measured and assert no time. Run them on a quiet machine, compare like with like (same machine, same Java, nothing else running), and read the cold host in repetitions of a few: it is seconds.
