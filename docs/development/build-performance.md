# Build performance

How long KESTREL's build and verification take, where the time went, what was changed, how to verify at the right scope, and how
to see a regression. The commands are in the [runbook](runbook.md); the rules the tests follow are in
[test-determinism](test-determinism.md). Raw measurements are not committed: `build/perf/` and `build/reports/profile/` hold them
after a run.

The aim is that **the cost of verification scales with the scope of the change**, without verifying less: no required test was
removed, no assertion weakened, no timeout shortened, the race detector is on everywhere it was, and every real integration still
runs against the real process.

These measurements concern **tests of KESTREL**, not the execution cost of tests using KESTREL. Track both independently: see the [consumer efficiency measurements](../guide/using/efficient-hosts.md) and [performance obligations](../policy/DEVELOPMENT_METHOD.md#performance-and-verification-obligations). Further optimization must preserve real-integration obligations and cannot substitute caching or parallelism for eliminating avoidable behavioral waits.

## Results

Reference machine: Intel Core i9-14900HX (32 logical processors), 64 GB, Windows 11, JDK 17.0.6, Go 1.26.4, warm Gradle and Go
caches, the local Gradle build cache. Baseline revision `0e4df5a1`; the other column is this change. Times are wall-clock unless
stated. One machine, one run per row except where stated: read them as orders of magnitude, not as promises.

| Workload | Before | After |
|---|---:|---:|
| Full ordinary `build`, every test executed, no cache (`cleanTest build --no-build-cache` before; `build --no-build-cache -Pkestrel.verify.fresh` after, two runs: 126 s, 127 s) | 469 s | 127 s |
| Forced rebuild of everything, including compilation (`build --rerun-tasks --no-build-cache -Pkestrel.verify.fresh`) | not measured | 142 s |
| Unchanged repeat of `build` | 313 s (the remote suite re-ran every time) | 1.2 s (three runs: 1.18, 1.23, 1.18) |
| A new worktree of the same commit, warm shared caches | not measured | 7 s |
| Two such full fresh builds at once, in two worktrees (the several-agents case) | not measured | 144 s and 129 s, both green |
| Java production change in `kestrel-domain`, then `build` | not measured | 8.3 s |
| Java test-only change, then `build` | not measured | 1.4 s |
| One bites class (`--tests '*ResponsePatchContractBitesTest*'`) | not measured (that class waited 10 s) | 2.5 s |
| `checkFast`, warm | not defined | 1.1 s |
| Three rows of the remote Go suite (`-Pkestrel.goRun`) | not measured | 7 s |
| Go test-only change, then the Go tasks | the sidecar was rebuilt; vet and tests ran on every build | the sidecar is not rebuilt; vet and tests run (4 s) |
| Go production change, then the Go tasks | the same | sidecar, vet and tests run (4 s) |

### CI (GitHub-hosted runners, one run each: the last green run on `main` and this change)

| Job | `main` | This change |
|---|---:|---:|
| `jvm` (`build -Pkestrel.verify.fresh`; the critical path) | 1,096 s | 799 s |
| `dist` (`verifyDistribution`) | 955 s | 468 s |
| `remote-integration-acceptance` | 908 s | 340 s |
| `go` | 269 s | 529 s (now also runs the incrementality script) |
| `docs`, `docker-witness` | 340 s, 235 s | 255 s, 222 s |
| Total over all jobs | 3,803 s | 2,613 s (-31%) |

That table was measured before the cleanup described next, so its `remote-integration-acceptance` row and the extra work of the `go`
job no longer exist in CI.

The critical path fell by 27% and the total work by 31%, not to under five minutes: a hosted runner has four processors, so the
parallel suites have a quarter of the room they have on the reference machine, and the `jvm` job asks for fresh verification (nothing
cached). One run each, with runner variance, so read these as a direction.

The `jvm` log timestamps show why it stays above five minutes: it is CPU-bound, not badly ordered. Setup takes 75 s; compilation and
the unit tests are done by about 240 s; from there `kfake-backend:test` (which started at 334 s, once its dependencies were built)
shares the four processors with the `-race` Go tests of the sidecar and the remote suite, and the build ends at 731 s. Real-sidecar
contract time plus race-enabled Go time is more CPU work than four processors do in five minutes, so reaching five minutes there
needs more processors (a larger runner) or splitting the job across runners, which spends more compute in total. The `go` job was longer in that run because it
then also ran `test-go-incrementality.sh`; none of the infrastructure acceptance scripts runs in CI any more (see below).

The targets of the initiative were provisional: full build under 5 minutes (met, 127 s), a targeted verification under 60 seconds
(met), an unchanged build under 10 seconds (met), a fresh worktree reusing completed work (met: 7 s).

### CI as configured now

Routine CI verifies the product and its current distributable artifacts; the tests of the infrastructure that builds, releases and
documents it run on demand, after a change to that infrastructure ([when](#when-to-run-the-infrastructure-acceptance-scripts)).

| Job | What it verifies | No longer in it |
|---|---|---|
| `jvm` | `build -Pkestrel.verify.fresh`: compilation, unit tests, backend contract, architecture, Go vet and race, the remote suite against a real host | `check-build-lifecycle.sh` |
| `go` | `generateGoWire`, then standalone `go build ./...` | `test-incrementality-lib.sh`, `test-go-incrementality.sh` |
| `dist` | `verifyDistribution` (which includes the pinned-artifacts acceptance: `acceptPinnedRemote`, `acceptPinnedRemoteConsumer`) and `releaseAssets` (the release packaging, at the development version) | `test-release-flow.sh`, `test-check-pr-title.sh`, `test-gradle-retry.sh` |
| `docker-witness` | The Docker-network reachability witness | |
| `docs` | One `docs` build: Javadoc, protobuf reference, Buf lint and breaking, snippets, strict MkDocs, offline site check | `docs-venv-recovery.sh`, `docs-reproducibility.sh` |
| `docs-examples-gate` | Requires `docs`, `jvm` and `dist` | its need of `remote-integration-acceptance` |
| `title` (pr-title workflow) | The Conventional Commit PR title | |

The `remote-integration-acceptance` job is gone: it ran `acceptPinnedRemote` and `acceptPinnedRemoteConsumer`, which `verifyDistribution`
already depends on, so the `dist` job runs the same tasks and the obligation (G4) is unchanged. **Branch protection:** if
`remote-integration-acceptance` (shown as `build / remote-integration-acceptance`) is a required status check, remove it, or the pull
request waits for a check that no longer reports. The `build-model` job added earlier in this work never became required and is gone too.
Not changed: fresh verification and the race detector in `jvm`, the sidecar's reproducibility inside `verifyDistribution`, the
post-merge build on `main`, real-Kafka conformance (opt-in).

### Work, not only wall-clock

Wall-clock is bounded by the longest module, because Gradle runs the modules at once. Total work fell as well:

| | Before | After |
|---|---:|---:|
| Summed test-class time, Java (171 classes) | 1,002 s | 520 s |
| `:kestrel-tests:backend-contract:test` | 283 s | 14 s at the default parallelism (50 s serial) |
| `:kestrel-backends:kafka-real:test` | 126 s | 8 s |
| `:kestrel-tests:kfake-backend:test` | 468 s | 124 s (4 forks; 481 s serial) |
| `:kestrel-tests:remote-go:goTest` (`-race`) | 316 s | 19-22 s |

What each number is made of is below. Parallelism lowers wall-clock only; the removed waits and the removed host launches lower
the work.

## Where the time went (baseline)

The runbook's figures (14 minutes for the backend contract, 5 for the real sidecar) did not hold on the reference machine; they are
corrected. Ranked by contribution to the critical path:

1. **`kfake-backend`: 468 s, one class.** `KfakeBackendContractTest` ran 361 cases serially against one sidecar (395 s). Three cases
   were 132 s of it; 21 cases took 5 s or more, 292 under half a second.
2. **`remote-go`: 316 s.** 201 tests each launched their own host JVM (185 launches, about 0.4 s to ready and 0.5 s to exit: about 160
   s of overhead in all), serially, with `-race`.
3. **`backend-contract`: 283 s.** The bites tests run every contract method against each deliberately flawed double, and a flaw that
   suppresses an expected event waited out the real-time observation timeout (10 s default) for each method that needed it:
   FrameCorruption 50 s, ResponseSnapshot 50 s, Observation 48 s, RequestScope 40 s.
4. **`kafka-real`: 126 s**, of which two `CleanupTest` cases were 120 s (below).
5. Smaller: `kestrel-host` 33 s (one 20 s case waits out a real transport-death deadline), `grpc` 14 s, `architecture` 12 s.

Not a bottleneck: the cross-compiled sidecars. Building all five platforms takes 8-13 s on this machine; configuration is 0.6 s of
a 1.2 s unchanged build, so the configuration cache was evaluated and not pursued.

## What changed

### Waits that are gone

- **A failed real-Kafka startup waited 60 s too long** (`kafka-real`, production code). The startup admin client had
  `request.timeout.ms` at the startup bound but `default.api.timeout.ms` at 60 s, and closing a client waits for its pending call.
  The two `CleanupTest` cases that start a cluster that cannot be reached spent a minute each. Both timeouts are now the startup
  bound (`StartupAdminConfigTest` pins it). The same seven cases pass in about two seconds.
- **Observation waits end at a controlled logical deadline** (`backend-contract`). `ObservationProbe` measures its wait on a
  `TimeSource`; a bites double runs on a `ManualTimeSource`, and a `LogicalDeadlineDriver` advances it to its next deadline only
  when every registered participant is blocked and the double has nothing in flight. Supported waits publish a committed park
  at their mechanical blocking boundary, and the registered wait must still be unreleased (see test-determinism.md). The wait ends with the intended assertion at its logical deadline instead of 10 real seconds. The independent real-time watchdog is kept (30 s floor); it throws
  `ObservationProbe.WatchdogExpired`, which is an infrastructure failure and never counts as detection. An idle double still
  keeps waiting for a later event (the existing controls are unchanged and four were added: the logical boundary, an early
  event, incomplete evidence, the watchdog).
- **The negative controls are more specific, not less.** `ContractRunner` keeps three outcomes apart (an assertion failure detects,
  `TestAbortedException` skips, anything else is infrastructure). `src/test/resources/flaw-expectations/<Contract>.properties`
  states, per flaw, which contract methods must be the ones that detect it, and a count of methods run, so that a different
  detector, a collateral exception or a dropped method fails, and which methods are skipped (`<label>.skipped=`), so that an applicable
  method that starts to skip cannot pass as one that detected nothing. `FlawMatrixCompletenessTest` proves the whole flaw x method
  matrix is still executed.
- **Two kfake waits.** The crashed-broker case went from 60 s to 15 s and the credential case from 16 s to 8 s: the same bounds as
  before, no longer followed by an admin client waiting out its API timeout, and two clients that waited one after the other now
  wait together.
- **Remote suite.** A fixed 500 ms sleep after killing a backend is now a wait for the process to be gone; a settle pause after a
  rebalance is removed (the counters already awaited are the event); the negative TLS/SASL produce cases end at the first failed
  connection that *is* the rejection they are about, instead of 6 s of client retries (a refused dial, a reset or a timeout is not
  evidence of one, and fails the test). The rest are inherent bounded absences and are documented where they are.

### Verification that fails closed

The infrastructure that proves the product correct has to hold itself to that standard. An independent review of this change found the
following in it; each is fixed in this change, with a test that fails without the fix.

- **Quiescence of the logical-deadline driver is asked, not sampled, and fails closed (#306).** A thread that has just been woken reports
  `WAITING` until the scheduler runs it, so "every thread is waiting for 3 ms" could take a thread about to act for a blocked one. Waits
  that can have a thread of a run in them register every way they can end (`RunWaits`: a probe's condition, watchdog and logical deadline;
  a latch reaching zero; a joined thread ending); a thread is blocked only if it waits and none of them holds, and anything that is not
  registered is taken to be able to act, so the clock does not move for it. The run is looked at twice and the two looks must agree with an unchanged readiness generation (waits
  are numbered, so a thread that was released, ran and entered another wait between them is seen), the clock decides once more while it owns
  advancement and reads the deadline and moves under that same ownership (`ManualTimeSource.advanceToNextDeadlineIf`), and a double on
  logical deadlines is bound to its run and refuses a recording from a thread that is not of that run (membership of another run is no
  better), so recordings outside the supported execution model are explicitly rejected. Registered actor, wait, timer and delivery transitions notify the driver directly, with a timed fallback for uninstrumented releases; the snapshots are still not an atomic scheduler transaction. The double's delivery threads are known by
  identity and not by name, a timed latch wait is registered with its interruption and its real-time expiry (expiry is an infrastructure
  failure, never a detection), and a registered wait's release state and identity are read from one entry. The 3 ms reading is gone. What this is not: a general quiescence protocol for arbitrary concurrent code. Ownership of advancement is one atomically published value, so a
  refused or failed advance leaves no registration behind. Controls (each red against a driver without the property): a released-but-parked
  actor, an unregistered actor, an unregistered invoker, a decision that fails the clock's second look, a thread released and blocked again
  between the two looks, a stimulus from outside the run or from another run, a thread that only carries a delivery thread's name, a latch
  that expires inside a run, and a thread that left a wait while it was being asked about.
- **A security refusal ends on the evidence of the intended rejection.** The early termination accepted any failed connection. It now
  requires a TLS certificate verification failure or a SASL authentication failure, as the test states; unrelated failures and
  watchdog expiry fail the test with what they saw, and an acknowledged record wins over rejection evidence seen on another connection
  (`settle`). Controls without a host: the classification table, a refused dial that is evidence
  of neither, and a certificate the client rejects that is a TLS rejection and not a SASL one.
- **A result of the remote suite is keyed on how it was run.** The effective parallelism, the environment the suite and the host read
  (`KESTREL_HOST_TMPDIR`, `KESTREL_HOST_PATH`, the JVM option variables, `GOMAXPROCS`, `GORACE`, `GODEBUG`) and whether the run was a
  diagnostic one are inputs. A host for every test, a repeat count, a filter or a json stream is never reused or cached, and a normal run
  after one is not satisfied by it.
- **The acceptance of the build model fails closed.** `incrementality-lib.sh` gives a task exactly one state (executed, failed,
  up-to-date, from-cache, skipped, no-source, absent; it reads every line, because Gradle prints a header and a later `FAILED`), every
  scenario says whether the build must succeed or fail, and idle never includes absent. The library has its own negative controls
  (mutation-tested). The scripts refuse a dirty file and restore from copies of the contents. `test-remote-go-reuse.sh` (on demand, not in CI) runs the whole
  suite through the scenarios that matter, including a full run after a filtered one, and found that the old parser counted a failed
  task as executed.
- **The diagnostic mode of the shared host works.** `KESTREL_GO_DEDICATED_HOSTS=1` failed the whole suite: the accounting test, which is
  about the shared host, built its fixtures with the constructor the mode redirects. It uses shared fixtures explicitly; both modes
  pass.
- **Shared-host accounting holds where the straightforward path does not.** A creation whose answer never arrived is recorded by key
  and asked of the host at the end, and the answer is read for what it says: only `SUCCEEDED` with a resource, `SUCCEEDED` with one of the
  explicit "nothing was opened" outcomes (unsupported, inapplicable, cancelled) and `FAILED` say what happened (an `Opened` that names no
  session, an infrastructure error or a result that says nothing do not), `PENDING` is waited for (by asking again, bounded by a watchdog), and `UNRESOLVED`, a pending operation the watchdog still
  finds pending, or any other answer is an accounting failure reported against the test, which also retires the host (no later test
  runs on a host that may hold what nobody accounts for, and the package fails). A session is closed and read with the credential it
  was created with; a run's terminal state is recorded from the replies; and every session and run is asked again however it ended, so
  a reply that only claimed a close or a terminal state is reported against the test.
- **Generators are real inputs.** The generator executables and the imported schema files (not only the pins they are built from) key
  the bindings and their check; the Go environment model adds the architecture level, the C compiler and its flags and a workspace
  file; the production sidecar sources are every file of the module except what is proven not to be in it, so assembly, C or an
  embedded asset is covered without an edit.

### Parallelism, with isolation shown

- **backend-contract:** JUnit parallel execution, `-Pkestrel.test.parallelism` (default 4; 1/2/4/8/16 measured as 50/20/14/8/6 s).
  Audited: no mutable statics (one cross-test `lastCause` was removed), no ports, no files; each invocation has its own double,
  clock, thread group and driver. A real-time bound of 300-400 ms remains in some doubles, which is why the default is 4 and not 16.
- **kfake-backend:** the contract suite is seven partition classes (`KfakeBackendContract{Broker,ReadHold,GroupJoin,GroupLifecycle,
  Heartbeat,Transaction,Core}Test`) over a shared fixture, one sidecar per class, run on parallel forks (`-Pkestrel.test.forks`,
  default 4; 1/2/4/8 forks measured as 475/261/154/104 s). `KfakeContractCompletenessTest` finds every `BackendContractFixture`
  sub-interface and requires each to be in exactly one partition or in an explicit, reasoned exclusion list (empty today), so a new
  contract cannot escape; synthetic partition sets prove it bites. The two contracts that scan for free broker ports share one class
  (a test enforces it). `HonestyContract` is judged against the union of the partitions, and a test shows any single partition
  fails it.
- **remote-go:** a package host owned by `TestMain`, not by any test's `*testing.T`, serves the roughly 150 session-scoped tests; about
  35 tests keep a dedicated host (startup flags, host kill or restart, host output, backend killed under the host, principal
  isolation). Every test records the sessions and runs it opens; at its end the harness closes what is left, checks the session is
  refused as ended, and fails that test if the release does not work. `go test -parallel` defaults to `min(16, processors)`
  (`-Pkestrel.goParallel`; 1/4/8/16/32 measured as 121/29-40/20-23/14-24/14-17 s on the shared host); `-race` stays on.
  `KESTREL_GO_DEDICATED_HOSTS=1` forces a host per test.

### Gradle: what is reused and when

Every Go task declares what it depends on: the toolchain (`go env`), every source and fixture of its module, the stamped version,
the host classpath (by content), the sidecar (by content), the JDK and platform. A failed or interrupted run is never recorded.

| Task | Reused locally (up to date) | Build cache (another worktree) |
|---|---|---|
| `generateGoWire`, `checkRemoteBindings`, cross-compiled sidecars | yes | yes (deterministic: `-trimpath`, no build id, no VCS stamp) |
| `rebuildSidecar-linux-amd64` (proves reproducibility) | yes | **never** (a hit would hand it the first build's bytes) |
| `kestrel-backends:kfake:goVet`, `goTest` | yes, as Go's own test cache | no (some tests probe the machine, e.g. Docker) |
| `kestrel-tests:remote-go:goVet` | yes | no |
| `kestrel-tests:remote-go:goTest` | yes | yes, when every input matches |
| Java test tasks | yes | yes (unchanged policy) |

A filtered (`-Pkestrel.goRun`), repeated (`-Pkestrel.goCount`) or JSON-streamed (`-Pkestrel.goJson`) remote run is a different
question: it is never recorded as the suite's result and never served from the cache. The input and output modelling is the
reason `build` is 1.2 s when nothing changed and 7 s in a new worktree.

The production sidecar sources are a conservative superset of its import graph: every `.go`, `go.mod` and `go.sum` in the module
(the replaced `third_party/kfake` module included) except test files, the feasibility spike and its command. It is a path filter,
not a list of packages, so a new production package is picked up automatically; `internal/boundaries` and
`verifySidecarImportGraph` still prove the graph holds no spike package. Test-only and spike-only edits no longer rebuild the
sidecar. `third_party/kfake/go.mod` was not an input before; it is now.

**Fresh verification.** `-Pkestrel.verify.fresh` ignores everything recorded or cached: Java tests, Go vet and race tests, the remote
suite and binding check all run. CI asks for it. Reuse is a development convenience; evidence for a merge or a release is always
produced by the run being judged.

**Cache limits.** Go version, target, cgo and flags are inputs; the C compiler's identity is not (Go's own cache covers it when Go
runs, but Gradle will not run Go when it deems the task up to date). Use `-Pkestrel.verify.fresh` after upgrading the toolchain.
Concurrent builds share the Gradle user home, the local build cache and the Go caches, which are safe for concurrent use;
no build directory is shared between worktrees.

### Development and distribution assembly are separate

The distribution modules (`kestrel-dist/*`) are assembled by the distribution gates only. `kestrel-backend-kfake` embeds the checksums
of the sidecar of every supported platform, so assembling it cross-compiles five executables, which establishes nothing about
a change under development. `build` no longer assembles them; `verifyDistribution`, `publishToStaging` and the release tasks reach
every one through their publication tasks, build every platform, and verify contents, checksums, version coherence and
reproducibility as before. There is no partial or development variant of any distribution artifact, so nothing can be published by
mistake. (Cost avoided: 8-13 s here, more on a small CI runner; the main value is that the ordinary build contains nothing that is
not about the change.)

### The verification lifecycle

`build` stays the complete ordinary verification. Three tiers partition it, so a tier is chosen by what establishes the evidence:

| Task | Covers | Does not cover |
|---|---|---|
| `checkFast` | Every module's unit, component, architecture, determinism and conformance tests that need no real process; license headers | The backend contract (`checkBackend`), the host and Go consumer suite (`checkRemote`), distribution, docs |
| `checkBackend` | The backend contract against test doubles and against the real kfake sidecar; the sidecar's Go vet and race tests; the real-Kafka backend's Docker-free tests | Remote host and consumer, distribution |
| `checkRemote` | The remote host and the Go consumer suite against a real host JVM over the real sidecar (`-race`) | Backend contract, distribution |
| `build` | All three, and every module's assembly except the distribution | `verifyDistribution`, `realKafkaConformance`, `dockerWitness`, `docs` |

Choose by the behaviour changed, not by speed: a change to a contract or the sidecar needs `checkBackend`; a change to the host or
the remote API needs `checkRemote`; before review, `build` (and `verifyDistribution` for anything under `kestrel-dist`, the
protocol or the release). `.github/scripts/check-build-lifecycle.sh` checks against the Gradle task graph that the tiers partition
`build`'s verification, that none assembles a distribution artifact, and that `verifyDistribution` still builds every platform.

## Reproducing the measurements

```sh
./gradlew build --profile --console=plain         # wall-clock, per-task times: build/reports/profile
./gradlew perfReport                              # test time per module and class vs gradle/perf-budget.properties
./gradlew :kestrel-tests:remote-go:goTest -Pkestrel.goJson=build/perf/remote.json   # go test -json, per-test durations
./gradlew build --rerun-tasks --no-build-cache -Pkestrel.verify.fresh               # everything, from nothing recorded
bash .github/scripts/check-build-lifecycle.sh      # lifecycle contract (task graph only, seconds)
bash .github/scripts/test-incrementality-lib.sh    # the negative controls of the acceptance scripts' own checks (seconds)
bash .github/scripts/test-go-incrementality.sh     # what Gradle reuses and invalidates for the Go tasks (about 100 s)
bash .github/scripts/test-remote-go-reuse.sh       # when a result of the whole remote suite may satisfy a later run (about 4 minutes)
```

The other scripts of `.github/scripts/` that test infrastructure are listed, with when to run them, below.

`-Pkestrel.perf` writes the per-method durations of the bites matrix to `build/perf/bites-durations.csv`. Clean `build/test-results`
(`cleanTest`) before reading JUnit XML, or the report mixes old and new runs. Set `-Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe`
on Windows and quote every `-P` in PowerShell.

**Regression reporting.** `perfReport` prints test time per module and the slowest classes from the last run's JUnit XML and compares
them with `gradle/perf-budget.properties` (about twice the measured value), warning on an overrun; `-Pkestrel.perf.enforce` makes it
fail. It costs nothing to run. It is not a CI gate: timings depend on the machine, and a gate that fails on a noisy runner costs
more than it saves. A wait that comes back shows as one class far over its budget.

### When to run the infrastructure acceptance scripts

Routine CI does not run them: they test how KESTREL is built, released and documented, not what it does, and each costs more than the
change it would guard on most pull requests. They are kept as regression tools; whoever changes the infrastructure runs the matching
ones and says so in the PR (the table is also in the [runbook](runbook.md)).

| Script | What it protects | Run after a material change to |
|---|---|---|
| `check-build-lifecycle.sh` | the tiers partition `build`; no ordinary task assembles a distribution artifact (task graphs only) | the lifecycle tasks, what `build` depends on, the dev/dist split |
| `test-incrementality-lib.sh` | the negative controls of the checks below | `incrementality-lib.sh` |
| `test-go-incrementality.sh` | what Gradle reuses and invalidates for the Go tasks, and what it can never reuse | the declared inputs or outputs, caching or up-to-date policy, the toolchain or environment a Go task reads |
| `test-remote-go-reuse.sh` | when a result of the whole remote suite may satisfy a later run (runs the whole suite several times) | `goTest` of the remote suite, its parallelism or environment inputs, the diagnostic modes (`kestrel.goRun`, `kestrel.goCount`, `kestrel.goJson`, `KESTREL_GO_DEDICATED_HOSTS`) |
| `test-release-flow.sh` | the release scripts against a fake `gh` | the release scripts |
| `test-check-pr-title.sh` | the PR title validator | `check-pr-title.sh` |
| `test-gradle-retry.sh` | the dependency-resolution retry | `gradle-retry.sh` |
| `test-docs-publish-verify.sh` | the documentation publication's authorization and freshness checks against a fake `gh`; run by `DocsPublishVerifyScriptTest`, so the `jvm` job covers it | `docs-publish-verify.sh` |
| `docs-venv-recovery.sh`, `docs-reproducibility.sh` | the Python environment recovers when deleted; two clean builds produce the same site | the documentation toolchain: tool versions, the environment handling, anything that could make the site differ between builds |

What CI keeps for each area is the check of the real artifact: the actual `releaseAssets` packaging, the PR title of
the actual pull request, the normal `docs` build, and the Gradle behaviour that `build` itself exercises. A change that touches none of
the infrastructure above, a change to Kafka behaviour included, needs none of these scripts.

## What remains

The critical path of a full build is now `kfake-backend` (124 s of 127 s). What is left in it is real time against real processes:

- a crashed broker replaced (15 s) and the consumer-group error cases (heartbeat 36 s, SyncGroup 36 s, JoinGroup 8 s), which are real
  consumer joins repeated per error code, waiting for the coordinator's rebalance, already synchronized on the assignment callback;
- the held-read cases (about 20 s each), which are the 15 s hold bound under test; `FetchWaitTest` (35 s), the real `MaxWait`;
- `ObservationContractBitesTest` (24 s serial) keeps about 300 ms per flaw in
  `FaultArmingContract.aHandleWaitForAFaultThatDoesNotFireTimesOutWithATypedResult`: the production `SessionFaultLifecycle` takes a
  `TimeSource` only through a package-private constructor;
- `HostContractTest.c71` (20 s) waits out the transport-death deadline of a killed host.

Not measured: cold Gradle and Go caches (not safely repeatable without deleting the user's caches), more than two builds at once (the
parallel suites hold timing bounds of 300-400 ms in some doubles, and the sidecars and hosts are processes; on a machine with fewer
than the reference's 32 processors lower `-Pkestrel.test.parallelism`, `-Pkestrel.test.forks` and `-Pkestrel.goParallel`),
more than one CI run per job. Forks above 4 gain a little (8 forks: 104 s) at the price of memory; raise
`-Pkestrel.test.forks` on a machine that has it.

## Decisions for review

- **`build` no longer assembles `kestrel-dist/*`.** The release checks are unchanged and every distribution module is still reached
  by `verifyDistribution`; the `jvm` CI job no longer builds the distribution jars (the `dist` job does).
- **The remote suite and the Java tests may be restored from the build cache** in a worktree with equal inputs. CI is not affected:
  it passes `-Pkestrel.verify.fresh`.
- **The distribution run of the Go suite has no `-race`** (`kestrel-dist/build.gradle.kts`, the pinned run); it is the pre-existing
  difference between the pinned and the source-built suite. It also uses the shared host now. Its first CI run failed once (a
  producer's 30 s deadline, with the run sharing a four-processor runner with the rest of `verifyDistribution` at go test's default
  parallelism, the processor count); it is bounded to `-parallel 2` (`-Pkestrel.goParallel` raises it) and has passed in CI and locally.
  That one failure is the evidence that a parallel suite on a loaded small machine needs a bound that does not follow the processor count.
- **`remote-integration-acceptance` was removed** (it repeated the work of `dist`). `verifyDistribution` already depends on
  `acceptPinnedRemote` and `acceptPinnedRemoteConsumer`, so the `dist` job runs the same tasks and the obligation is unchanged. A required
  check of that name in branch protection must be removed by a repository administrator (this cannot be read or changed from the branch).
- **The infrastructure acceptance scripts are on demand** (see above): the trade-off is that the author selects the ones a change
  needs; CI no longer catches a regression in them on an unrelated pull request.
- **A pre-existing real-time flake (#305):** `ConnectionFaultContract.stallInputReadsUpToTheBoundaryAndNoFurther` failed once, on
  Windows under the load of three other builds, with 2.9999434 s against a 3 s lower bound. The sidecar counts the bound from when it
  first holds input, after the client's `sent`, so by construction the shortfall cannot happen, and it is not explained. A Go
  timer firing early against the JVM clock on Windows was tested and is not the cause (550 samples, none before the bound). It was
  not reproduced in 24 runs of the test alone under saturating CPU load, about 12 further full-suite runs, or four CI runs on Linux.
  The assertion is unchanged, because the only fix available is an allowance on an unconfirmed cause; its message now lists every arrival
  offset so a recurrence shows the cause.
- **The logical-deadline driver fails closed within a stated execution model** (#306, fixed here). It is not a general quiescence protocol:
  everything that can make something happen in the double must be a thread of the run, which the double enforces where it enters. A wait
  that is not registered holds the clock back and the test times out loudly, so a new contract that starts a thread must block it with
  `RunWaits.await` or a registered wait ([test-determinism](test-determinism.md)). Race exemptions are removed; exact detector cases and real-concurrency stress are separate. The updated detector matrix requires fresh verification.
- **The flaw matrix identifies the detecting method, not the assertion inside it.** Where a method has several failure paths, the
  expectation does not say which of them detected the flaw; recording the assertion would strengthen it.
- **The shared host's accounting releases and verifies what a test left open;** it does not fail a test merely for leaving a session
  open, because most tests rely on teardown. Failing them is a stricter policy that was not adopted.
- **The recorded flaw expectations** characterise what the runner observed over several runs: they pin current detection exactly but
  are not independent proof that each flaw should be detected by those methods. `ConnectionFaultContractBitesTest` (9 s) is not
  migrated to the logical-deadline driver, because its late observer advances the clock itself.
