# Deterministic tests

How KESTREL's own tests control time and asynchronous execution. The mandatory rule is in `AGENTS.md`; the development process is in [ai-workflow.md](ai-workflow.md); this file is the detail. Sections 1–9 govern tests of KESTREL itself; sections 9a–10 address efficient execution of scenarios that consumers use. Neither controlled internal tests nor deterministic fault placement establish native-client or real-Kafka fidelity. See the [development method](../policy/DEVELOPMENT_METHOD.md#performance-and-verification-obligations) for the separate verification responsibilities.

KESTREL's product is repeatable failure scenarios, so its own behavioural tests are held to the same standard: a test that passes or fails depending on how long a thread slept tells nobody anything.

## 1. The rule in one paragraph

Control time and asynchronous execution wherever feasible. Synchronize on explicit state transitions (an event delivered, a barrier reached, a thread blocked in a particular wait, a response recorded), never on elapsed time, silence or a stable count. Use real time and real I/O only to verify intrinsic integration behaviour or to bound a test so that a broken one cannot hang the build.

## 2. Classify a test by its claim

Classify by what the test claims, not by its module or its name.

| Class | Claim | Time, network, processes |
|---|---|---|
| **Pure domain** | A state transition or a value computation | None. Explicit inputs, no threads |
| **Component** | An actual implementation (runner, lifecycle, registry, transport wrapper, recorder, hold) behaves correctly at its temporal boundaries, under cancellation, expiry, loss, ordering and exact occurrence counts | Controlled: virtual time, in-memory transport, explicit gates |
| **Contract self-test** | A contract test rejects a deliberately flawed backend and accepts a conforming one (`*BitesTest`, `ObservationAssertsTest`, `ObservationProbeTest`) | Controlled wherever the double is ours to control |
| **Backend and transport contract** | A real backend implements the contract over the real protocol and lifecycle | Real: the sidecar, sockets, client libraries. Waits end on a completion event, not a pause |
| **End-to-end, conformance, distribution** | Real processes, launchers, artifacts, clients and real Kafka work together | Real. Never replaced by simulation |

A virtual-network or virtual-time test says nothing about real TCP, real clocks or a real client's timers. Each behaviour that moves to a controlled test keeps at least one real-integration test of the same capability (which one is named in the test or the change that moved it).

## 3. Java

### The seam

`studio.goodlabs.kafka.kestrel.application.service.TimeSource` is internal (it sits in an `internal`-classified package; no scenario, capability, wire or public API names it). It offers a monotonic `nanoTime()` and the timed waits the runners use (`awaitUntil(lock, condition, deadlineNanos)`, `waitUntil(monitor, deadlineNanos)`, `joinUntil(thread, deadlineNanos)`). The default is the system clock. The waits receive the lock or monitor the caller holds so that an implementation that controls time can wake the waiter at its deadline; like `Condition.awaitNanos`, a wait may return early and callers re-test their condition and the deadline.

**Deadlines are absolute.** A caller fixes `deadline = nanoTime() + bound` once and passes the deadline to every wait. A relative duration (`left = deadline - nanoTime()`) would let a controlled clock advance between the caller's computation and the wait's registration, and so extend a deadline that had already been reached; `ManualTimeSource` decides whether the deadline has passed under the same lock as `advance`, and returns at once if it has. A new wait takes a deadline, never a duration.

It is owned by the **execution owner**, never global: a `StepScenarioRunner` (`withTimeSource`), a `ClusterOpeningService`, a `SessionFaultLifecycle` and the `ObservedTrace.Signal` a run shares. Two runners with two time sources do not interact. Wall-clock timestamps on events use `java.time.Clock` where a test double stamps them; they are informative only (ADR-0006), and elapsed-time correctness is never derived from wall-clock subtraction.

### Engine actor and signal coordination

`TimeSource.ExecutionReadiness` is a run-internal seam, not a consumer scheduler API. The system clock uses a no-op observer; the controlled contract driver attaches the run-owned readiness observer before constructing the engine run. The engine registers workload, branch and restoration batches before launch, publishes actor body completion, and reports actual mechanical waits on engine signals, barriers and logical actor completion. Signal generations are published under the readiness guard before waking native waiters; no external call or clock query runs under that guard. Logical body completion does not establish native thread termination: physical joins still gate restoration. Controlled execution does not require a polling interval for these notifications (see `ExplicitActorClockCases.controlledScenarioLifecycle`, whose fallback exceeds its watchdog). The driver retains the compatibility fallback for foreign primitives, native termination and opaque waits. External network/process execution and caller-declared checkpoint quiescence are not virtualized or independently proved by this seam.

### The infrastructure (`kestrel-tests:determinism`)

Test-only; nothing published depends on it.

- `ManualTimeSource` implements `TimeSource` for tests.
  - `advance(d)` runs scheduled work, and wakes threads blocked in its waits, **at their own logical deadline** in deadline order, including work the earlier work schedules inside the window. The clock is never moved to the target first. `advance` returns only after each woken waiter has returned from its wait, which orders the wake and nothing the thread does next.
  - Equal-deadline callbacks are dispatched before timeout-wake timers, in registration order within each phase. A callback scheduling a callback for the current instant joins the callback phase; cancellation before dispatch removes the timer. A task is done after its body returns or throws, not when dispatch begins. This orders clock actions, not asynchronous evidence delivery, native thread execution or a foreign operation.
  - Cancelled work never runs; a runaway (work rescheduling itself at no delay) fails the advance; a failing task does not stop the others and is reported.
  - Advancement is not a distributed scheduler. `advance` guarantees that a woken thread has returned from its *wait*, not that it has finished processing the timeout or scheduled what follows. A test that needs the follow-on work (a retry scheduled when a deadline fires) waits for that state (`awaitWaiterWithDeadline` for the next wait) before advancing again; it does not assume the thread got there. Advancement has one owner: `advance` called while another thread is advancing, or from a task the clock is running, throws and names both threads, because overlapping advances let work scheduled for one second observe six. Every wait of a test runs on a thread the test watches with a real-time bound and interrupts on failure, so a broken implementation fails the test instead of hanging the build.
  - `outstanding()` and `close()` report what was scheduled and neither ran nor was cancelled, including threads still waiting.
  - `awaitWaiters(n)` returns when n threads are inside a timed wait, and `awaitWaiterWithDeadline(t)` when one is waiting until exactly `t`. They are states of the system, not durations. Use `awaitWaiterWithDeadline` for a boundary assertion: `awaitWaiters` can be satisfied by an unrelated wait (cleanup after a wrongly early expiry, say) and make "still waiting one nanosecond before the deadline" pass for the wrong reason.
- `ManualExecutor` runs a task only when the test lets it. An interleaving becomes a decision of the test (`advance`, then `runAll`), not a sleep that hopes a thread was slow. It does not replace real concurrency where concurrency is what is under test.
- Consumers enforce teardown: `VirtualWaits.assertQuiescent(threads, time)` stops the test's threads and fails on any scheduled work or waiting thread left. A test double that schedules on the clock (`ObservingBackend`) gives each session ownership of its work and cancels it when the session closes, starting no real timer thread on a controlled clock; the bites tests assert nothing is outstanding after every contract method, passing or failing, so a contract that leaks a session fails rather than hides.
- The infrastructure has its own tests (`ManualTimeSourceTest`): intermediate deadlines at their own logical time, equal deadlines, nesting, cancellation, exceptions, monotonic progression, runaway, isolation and teardown reporting.

### Writing a temporal component test

```java
ManualTimeSource time = new ManualTimeSource();
long start = time.nanoTime();
CompletableFuture<ScenarioOutcome> run = CompletableFuture.supplyAsync(
        () -> service.execute(scenario)); // runner built with .withTimeSource(time)
time.awaitWaiterWithDeadline(start + deadline.toNanos());   // blocked in exactly that wait
time.advance(deadline.minusNanos(1));
time.awaitWaiterWithDeadline(start + deadline.toNanos());
assertThat(run.isDone()).isFalse();                           // one nanosecond before: still waiting
time.advance(Duration.ofNanos(1));                            // at the bound: ends
assertThat(run.get(30, SECONDS)).isInstanceOf(...);           // 30 s is a watchdog, not a behaviour
```

Blocking workloads are an explicit latch the test releases or the runner interrupts, not `Thread.sleep(60_000)`.

### Waiting on an observation

No backend ends an observation wait by itself. An idle backend is not a complete one: another thread can be about to release a request, advance a controlled clock or close the session, and a double that was configured with a deliberate flaw is no more entitled to say "nothing more will arrive" than a correct one, because changing how the wait ends alongside the defect under test would let a bites test pass through an unrelated early failure. So the bound of a wait is on a clock, and only a clock concludes it:

- On a real backend the bound is on the system clock: a wait for an event that never comes ends after that much real time, as a failed assertion and never as evidence of absence.
- On a double whose time a test controls, the bound is a **logical deadline** (`ObservationFixture.observationTimeSource()`; the double's sessions report the same clock, `ObservationClock`). `ObservationProbe` waits with `TimeSource.waitUntil` on an absolute deadline. A wait for an event nobody can cause is concluded by `LogicalDeadlineDriver`: when every explicitly registered participant of the run is blocked (see `ContractRunner` and `RunWaits`) and the double has no recording on its way to a subscriber, nothing in the run can cause the event, so the driver moves the clock to `ManualTimeSource.nextDeadline()`, exactly there and never in arbitrary steps (a hold bound that falls before the probe's deadline comes due first). While any thread of the run can still act, or a recording is on its way, the driver does not move: an idle double is not a completed one. The detecting assertion is the contract's own, failing after its logical deadline, with no real time spent waiting for it.
- The real-time watchdog stays, independent of the clock (section 5): a wait on a controlled clock that nothing concludes ends after at least 30 s of real time with `ObservationProbe.WatchdogExpired`. It is an infrastructure failure of its own type, deliberately not an `AssertionError`, and is never counted as a contract detecting a flaw.

**Ownership precedes readiness.** `RunWaits` registers the contract invoker, each contract-created actor and each double delivery actor before launch. Start contract actors with `RunWaits.fork`, join them with `RunWaits.join`, and await their futures with `RunWaits.get`. The driver itself is registered because scheduled callbacks run on it. Its thread and the double's delivery threads are excluded from ordinary readiness checks by identity: the scheduler owns advancement and the double's in-flight count accounts for delivery activity. A thread group locates the run context; neither membership in a group nor a thread name confers ownership. The scheduler and cleanup use the explicit registry, not JVM thread enumeration or lock identity. A registered but unlaunched actor is runnable work. An actor in an unregistered wait is also treated as able to act. This model requires all causal participants to be registered; do not create raw threads or unowned executor tasks in contract methods.

**How the driver decides that time may advance.** Normal contract waits use a committed mechanical park, not the JVM's blocked-state indication. The observation probe evaluates its predicate and establishes its watchdog while active; `TimeSource.WaitBoundary` publishes the park only after `ManualTimeSource` installs the actual deadline. The park is withdrawn on every return (including interruption and early/spurious wakeup) before caller code resumes. Use `RunWaits.Gate` and `RunWaits.Task` for new controlled contract gates and futures. They publish release/completion notifications; their run ownership is checked. The legacy JDK latch, join, `FutureTask` and `CompletableFuture` operations also commit before their mechanical wait; unrecognized implementations and subclasses are refused in a logical run because they could execute arbitrary application code. Each park has an explicit release condition (event, latch, target termination, future completion, logical deadline, interruption, and the relevant real watchdog). If it holds, the actor is runnable even before native scheduling. Opaque wait bodies exist only as package-private adversarial test seams and additionally require native blocked state. The driver's two looks must agree on each blocked actor's wait registration and the run's readiness generation must remain unchanged during the snapshot; returning from a nested wait creates a new registration even when restoring an outer wait. Delivery in flight prevents a quiescent decision. `ManualTimeSource.advanceToNextDeadlineIf` revalidates the decision while owning clock advancement. The queue guard then protects deadline selection and movement; the readiness owner checks the validated generation and commits the clock write under its own monitor. Lock order is clock guard → readiness; no arbitrary predicate or callback is invoked under both. This makes instrumented readiness changes and the time move mutually ordered. It does not make native JVM releases or foreign actor state changes atomic.

**Failure and teardown.** The double refuses recordings from unregistered actors, including actors in the same thread group. A registered wait from an unowned actor is refused. The harness retains these violations, uncaught actor failures and watchdog expirations as infrastructure failures, even if a contract catches the exception or subsequently fails an assertion. `ContractRunner` joins registered descendants, including descendants launched during cleanup. It seals and interrupts the scope on failed termination; a closed scope with a surviving actor retains its context so the actor cannot fall back to unmanaged `fork`. It cannot forcibly reclaim arbitrary uncooperative code. `ExplicitActorClockTest`, `LogicalDeadlineDriverTest`, `RunWaitsTest` and `ContractRunnerTest` exercise launch-before-readiness, explicit joins and futures, release-before-rescheduling, ownership violations, nested wait epochs, watchdog classification, and closure. The contract harness no longer checks the native WAITING state for supported committed parks. Registered launches, committed park entry/exit, timer queue changes, manual advancement completion and delivery-count transitions notify the driver through a run-owned readiness generation. A generation change between a decision and its park prevents a lost wakeup; a change during a snapshot invalidates it. A five-millisecond real-time fallback still rechecks uninstrumented releases of JDK primitives, actor termination and opaque adversarial waits (which still check native blocked state). Controlled gate releases, park transitions, registered actor membership and double delivery-count transitions change state and generation together. Future completion and native thread termination retain their JDK execution boundary; the fallback is not eliminated. A clock action at a deadline is not a guarantee that all asynchronous consumers of its effects have run. Engine-created actors and engine-owned waits now participate through the internal readiness seam (`ExecutionReadiness`, `RunActors`). `ExplicitActorClockCases.controlledScenarioLifecycle` exercises subscription establishment, cooperative checkpoint, parallel witness/barrier, workload completion and delayed restoration without relying on the polling fallback (60 s fallback versus 30 s watchdog). Physical joins remain a separate cleanup boundary. External I/O, native interruption and uninstrumented primitives are not covered by notification-only guarantees. See [system verification](system-verification.md) for the verification boundaries and acceptance procedure.

`ContractRunner` keeps the three outcomes of a bites run apart: an assertion failure is detection, a `TestAbortedException` is a skip, and anything else (another exception, the watchdog, a leaked wait, a thread that does not end, a failure to set up) is an infrastructure failure, never detection. An assertion is also not proof that the intended one failed: `src/test/resources/flaw-expectations/<Contract>.properties` states which contract test methods must be the ones that fail for each deliberate flaw, and a failure in any other method is reported as unrelated. Race exemptions are forbidden. Deliberately ordered detector cases and real-concurrency stress invariants are separate tests; the few exceptions that a flaw makes a contract's flow throw instead of failing an assertion (an answer absent where it is read) are pinned as `errored`, also not detection. `FlawMatrixCompletenessTest` holds the table whole (a flaw cannot be dropped, or added, without saying which test must detect it), `ContractRunnerTest` and `LogicalDeadlineDriverTest` the mechanism. `ObservationProbeWaitTest` holds the negative controls: an idle double keeps waiting for a late event; on a controlled clock the wait ends with the event only when the clock reaches the scheduled bound; a logical deadline is met exactly at its bound without real elapsed time; incomplete evidence never reports a pass; broken synchronization is stopped by the real-time watchdog. A bites test whose double cannot run on a controlled clock (its traffic moves the clock itself, as the late observer of `ConnectionFaultContractBitesTest` does) keeps the system clock and pays its bound once per wait.

`ObservationProbe` is released by the callbacks that change what it is asked about (subscribe, event, error, completion), under one monitor. Its timeout is never evidence of absence (a logical deadline on a controlled clock, a real-time bound otherwise; on a controlled clock the real-time watchdog is separate). A contract that asserts absence or an exact count waits for an event that **concludes** the stimulus (the response to the request, the terminal event of the operation) and judges on the complete evidence, never on a sample taken when the client returned: recording a response can trail the client's receipt of it (ADR-0006).

## 4. Go

`testing/synctest` is stable in Go 1.26. Run the *actual* code in a bubble: virtual time is exact and instantaneous, so a boundary is asserted to the nanosecond.

- `synctest.Test(t, func(t *testing.T) { ... })` creates the bubble. Virtual sleeps are legitimate when elapsed time is the behaviour under test. A real sleep that guesses another goroutine's progress is not.
- `synctest.Wait()` reaches quiescence: use it before every absence assertion ("has not been released") and to reach a state before acting.
- Everything the bubble waits for must be durably blocked. A real socket is not, so the bubble must not contain real network I/O: a cluster under test is started with `cluster.Spec.Network` set to the vendored `kfake.VirtualNetwork` (`Listen`, `DialContext`) and the clients dial through it. The virtual network keys listeners by port: set `Endpoints.BasePort`, and use 127.0.0.1 or localhost. `net.Pipe` serves for tests of the transport wrapper on its own.
- `Spec.Network` is a narrow seam: nil functions are the operating system's. The production default is real TCP, and real-TCP tests remain. `third_party/` is not modified for any of this (ADR-0018).
- An in-memory connection has no local port. The transport takes a connection's port from its listener, which is the same value on a socket.
- Tests that need the real clock keep it: TLS certificate validity, TLS over real TCP, subprocess and gRPC-process tests.
- Keep `-race`. A bubble reports goroutines left blocked when it exits, which is a leak check for free.

```sh
go vet ./...
go test -race -count=1 ./...
go test -race -shuffle=on -count=50 -run 'TestName' ./adapter/cluster/        # converted tests
GOMAXPROCS=1 go test -race -count=20 -run 'TestName' ./adapter/cluster/      # also 2 and 8
```

## 5. Time domains

| Domain | Source | Notes |
|---|---|---|
| Logical scenario time | the execution owner's `TimeSource` | deadlines, cleanup and drain bounds, fault waits |
| Backend-local behavioural time | the backend (Go timers: holds, stalls, pacing, retention) | exact in a synctest bubble; real in a sidecar process |
| SUT and participant time | the system under test | **not** controlled by any of this |
| Real infrastructure and watchdog time | the system clock | process supervision, gRPC deadlines, test hang guards |
| Wall-clock timestamps | `java.time.Clock` / `time.Now` | informative; authoritative order is the event sequence (ADR-0006) |

Use monotonic time for durations and deadlines. A watchdog must still fire when logical time cannot advance: it stays on the system clock and bounds the test, never decides its verdict.

## 6. Explicit completion

- A response is recorded after its write returns, so it can trail the client's receipt. `ObservationTraffic.lastRecordedSequence` therefore reports what was recorded when it was read. Against the kfake sidecar it is the *settled* watermark: the sidecar first waits until every response that has reached a client is recorded (`/sessions/<id>/settled`; the plain `/latest` is only a watermark). That establishes one thing: every response that reached a client has been recorded. Three boundaries are different things: the recorder's watermark (evidence recorded so far), the settled response watermark (response writes accounted for and recorded), and stimulus completion (all the evidence of an identified operation recorded). `settled` is only the second. What a client call causes without a response being written (a connection the backend closes or resets, a response withheld, dropped or retained, a request never acknowledged) is not counted by it and can be recorded after it returns. It does **not** establish completion of a request still being processed either, and it is not a causal barrier of a stimulus. Do not use it, repeated queries of it, a stable count or a quiet period as completion of anything else: wait for the identified terminal event of the operation (a `ResponseWritten` or `ConnectionClosed` of that request), or collect a closed trace.
- Distinguish a **complete bounded observation** from a **live prefix**. Strict causality (`ObservationAsserts.assertOrderAndCausality`) needs a causally complete trace: collect it from the start of the session. A subscription from a rule's arming cursor is a *partial window* (ADR-0006: the cursor is the sequence of `RuleArmed`), so a response in it can name a request observed before it. A cause missing from the window is **not** evidence that it came earlier: an identifier proves nothing about a position, and the absence of a request's observation from a window does not show it precedes the window. So a window is validated against the trace from the start of the session that the caller collected independently (`ObservationAsserts.assertCausalityOfWindow(session, window)`): the window must be exactly the tail of that trace, and the whole of it must pass the strict check (a cause that exists nowhere, of the wrong type or of another request fails). Identify the behaviour under test by rule, request and arming identity, never by assuming no other traffic was in flight.
- Absence is concluded over completed evidence, never over a silence: do not assert "no X" because nothing arrived within a bound. Establish that the stimulus concluded (the terminal event of each request is recorded), that the stream is intact (`probe.error()` empty), and then assert over what was delivered.
- Virtual time does not establish happens-before or deterministic thread scheduling. Establish the interleaving you claim with a gate, a latch, a `ManualExecutor` or `synctest.Wait()`. A test of a specified interleaving is not a proof of race safety.

## 7. Non-vacuous negative assertions

A negative assertion ("no early release", "nothing recorded before the bound", "no FaultApplied") passes trivially if the fixture cannot record the prohibited event or if it has not arrived yet.

1. Reach quiescence or a concluding event first (`synctest.Wait()`; the response is recorded).
2. Prove the fixture can record the prohibited event: a deliberately flawed double or a temporary production mutation must make the test fail on its own assertion. A skipped or aborted test, a bubble deadlock or a 30-second watchdog is not a clean detection.
3. A mutation that the boundary cannot observe (a check after a wake that fires exactly at the deadline) is an equivalent mutant. Use the mutation that moves the boundary.

## 8. Regression sensitivity

Use the existing infrastructure: `ObservingBackend` with its flaw enums and the `*BitesTest` classes (a flawless double fails nothing, each departure fails something), the Go negative controls (`bash negative-controls.sh` in `kestrel-backends/kfake`), and targeted temporary mutations of production code for temporal tests. Restore every mutation; `git diff` must show only intended changes. No general mutation-testing framework is used.

## 8a. A completed action is not proof that its consequence was recorded

An operation that returns, or a signal that was sent, establishes that operation or signal and nothing more. A component that relies on a downstream consequence must wait for evidence of that consequence. The boundaries where this has failed in KESTREL:

| Boundary | Assumption that failed | What establishes the consequence |
|---|---|---|
| Consumer control lane to poll thread | `KafkaConsumer.wakeup()` interrupts the poll it was meant for. When the thread is not in `poll`, the next blocking call (a `commitSync`) takes it. | The commit is retried against one absolute deadline; the wake-up is not recorded as a client error (`GroupMember.commit`). |
| Kafka response to observation recorder | A response a client has read has been recorded. A response is visible to its client before its `ResponseWritten` is recorded. | A state read drains the responses in flight before it fixes its frontier, and fails rather than answer short (`Session.begin`). |
| Response record to the next request, on another connection | A client sends its next request only after it has read the previous response, so the response is recorded first. Within one connection the broker reads no request until the response is written and recorded; across connections (a coordinator answer, then a partition leader) nothing ordered them. | The request loop lets the responses already on their way be recorded before it observes the next request (`Engine.SetBeforeObserve`, `Transport.AwaitRecorded`); `TestARequestIsNeverObservedBeforeTheRecordOfAResponseItsClientHadRead` is the negative control. |
| Response record to a control action | A controller acts (arms or disarms a rule, releases a hold, mutates the cluster) after the workload reached a checkpoint, so after clients read their responses; its events are sequenced after theirs. | `Session.Settle` runs first in every stimulus RPC; `TestAControlActionWaitsForTheRecordOfAResponseItsClientHadRead` is the negative control. |
| Workload checkpoint to state witness | Reaching the checkpoint means the armed fault has occurred. | The experiment observes the event (`AwaitHold`, `AwaitFaultApplied`) before it takes the frontier witness that must include it. `WitnessCausalOrderTest` fails a catalogue scenario that waits for a rule already armed when its frontier was taken. |
| Socket read to connection evidence | A completed read means the peer closed. | Only end-of-stream or a reset is closure; any other byte is a violation (`ControlledPeer`). |

Both barriers were found by making the recorder slow on purpose, not by waiting for CI. Recording each response after a random delay of up to 30 ms (20 ms for the second case) made `transaction.overlapping-init-fencing` fail on every repeat before the request-ordering barrier and pass on every repeat after it, and made `metadata.pipeline-isolation` fail on six of eight repeats until control actions settled first. The failure had been intermittent on CI runners, where the recorder is descheduled for that long, and absent on a development machine, where it is not. A fault of this kind is reproduced by widening the window it needs, not by looping the test.

The request barrier is bounded (two seconds) and fails closed. If the responses already on their way to clients are not recorded within the bound, the request is still served but the observation fails with a transport defect, so no consumer is given a trace that claims an order it does not have; once failed, later requests do not wait again. The bound is a watchdog, never what decides the order. Its residual cost is interference: a client that sends a request and never reads the answer blocks its response write, which holds every other client's next request for the bound, once, and then ends the trace in failure. That is deliberate and conservative (a failed trace, never a wrong one), and it is covered with a real blocked socket write as well as with a suspended recording. Responses held or withheld by an armed fault are not on their way to a client and take no part in the barrier, so releasing a hold is never delayed by it.

The state-read barrier is conservative by design. It waits for the writes already in flight when the read begins, so unrelated traffic that starts later cannot postpone it. It still waits for unrelated writes that began earlier, and a write whose client never reads can hold it until its bound (10 s), when the read fails with `ErrRecordingBehind` instead of answering with a frontier that may be short. It ends early, with the caller's own error, when the caller's context ends.

## 9. Real-time exceptions

Legitimate and individually justified: watchdogs and hang guards; process supervision (`ManagedProcessTest`: a child that must really exit); real TLS and certificate validity; measurements that are the contract (a recorder's real throughput, a client's real reconnect); real Kafka conformance; distribution and consumer-acceptance runs. Where actual elapsed time is part of the contract, measure the operation or the transition, not when the observing thread resumed.

Individually justified real-time waits that remain in Java: `FaultArmingContract.aHandleWaitForAFaultThatDoesNotFireTimesOutWithATypedResult` (300 ms: the production `FaultHandle.waitMatched` waits on the system clock and its typed `TimedOut` result is what is asserted; it runs once per flaw of the observation bites matrix); `EndpointsContract.awaitReleased` (the operating system's release of a listening port has no event to wait on); `GroupLifecycleContract.awaitGroup` and `TlsContract.handshakesWhen` (a real coordinator's and a real TLS stack's own timers and counters); `ManagedProcessTest` and `StubChild` (a child process that must really exit); `HoldContractBitesTest` case `RESOLUTION_CAUSED_BY_THE_MATCH` (3 s: the production typed handle `FaultHandle.waitResolved` waits on the system clock for a resolution that the flawed double never records, and its timed-hold siblings need the full watchdog on the same clock); the Go twins that read a real socket with a short deadline, each audited: `tls_replace_resumption_test` (a TLS 1.3 session ticket is processed by a read that otherwise blocks, with no event to wait on), `group_protocol_native_test` (a real franz-go member polls until the real group coordinator reports it joined; the 15 s bound is a watchdog), `cmd/kestrel-kfake` sidecar-process absence tests; every other short deadline is inside a synctest bubble (exact and virtual) and the rest are 2-30 s watchdogs; the connection-pacing step of the double's `elapse` and the real-timer branch of `ObservingBackend`, which verify a real clock; `kfake-backend`, end-to-end, distribution and real-Kafka runs. The host's gRPC long-poll and infrastructure deadlines stay on the real monotonic clock by decision (host RPC deadlines are an infrastructure concern, not behavioural time); its stream backpressure waits on the transport's readiness callback (`ReadyGate`), never on a poll.

Not legitimate: a sleep that lets a goroutine "get there", a `time.After` that asserts nothing happened, a polling loop where an event exists, a tolerance widened until a flake stops. A test that needs one of these needs an explicit synchronization point first.

Go: every `time.Sleep` in the kfake tests was audited. All but eleven run inside a `testing/synctest` bubble, where they are virtual and are the stimulus (a bound passing one nanosecond early and on time). The eleven real ones decide no verdict: load pacing of a stress producer (`recorder_test` 50 µs, `close_connections_test` 1 ms and 5 ms, `recovery_test` 1 ms, `connection_stats_test` 1 ms), the settling pauses of a benchmark (`recorder_test` 50 ms and 20 ms, which are not part of `go test` without `-bench`), the real-time sweep of the race window that is the test (`pending_fetch_races_test`, two sleeps), and the two real-TCP twins of the bound tests (`hold_bound_test`, whose exact forms run virtually). Real read deadlines in the real-TCP stall, pace and TLS twins are the bound of a hung test (`holdSettle` and similar), never evidence of absence.

No automated scanner rejects `Thread.sleep` or `time.Sleep` wholesale: virtual sleeps inside a bubble, integration timing measurements and watchdogs are all correct. Review catches the rest, and the mutation rule in section 7 is the check that a negative assertion means something.

## 9a. Efficient scenario execution

A catalogue scenario is executed by KESTREL's own qualification and by every consumer of the catalogue, so its elapsed time is a product quality attribute alongside correctness, determinism, portability and evidence integrity. A scenario must not wait where explicit synchronization or sufficient evidence can establish completion; extended execution time needs a behavioural or technical justification.

State which of three obligations a wait serves, because each ends differently and none may stand in for another:

| Obligation | Ends when | Must not |
|---|---|---|
| Eventual satisfaction: required values become observable before a deadline | promptly once the obligation is satisfied | keep a fixed interval running after it is satisfied; finishing the batch in hand, admitting the evidence and cleanup are not a violation |
| Complete observation of bounded state | the specified state has been completely observed | treat the current end offset or last stable offset as proof that effects **within the assertion's scope** have finished: outstanding requests, retries and transactions of that scope can still land (activity outside the scope may legitimately continue) |
| Sustained temporal observation: no forbidden effect throughout an interval | the interval expires, or at once on a violation | succeed early because nothing has appeared yet |

An observed rejection or explicit error verdict is a positive observation, not an absence: wait for it, and end when it arrives. Choose the earliest completion the assertion justifies, without weakening a behavioural obligation, exact cardinality, duplicate detection, an independent witness or a negative observation. Separately, configure incidental client timeout, retry, backoff, session and heartbeat intervals for a lightweight simulation as one coherent set (they constrain one another). Record the effective configuration; preserve relative timing constraints and absolute semantic durations (a delivery-timeout, expiry or session-expiry scenario). Real infrastructure watchdogs are a separate domain, never scaled to manufacture a result.

Today `ReadValuesWindow` always reads for its whole declared interval (see `docs/design/observation-window-semantics.md`), so a long window must state which obligation it serves; do not use one as a visibility wait. Where the records are a predictable prefix, `Readback` already completes when they are read. Measure before and after: per-action elapsed time shows which wait is responsible; report whole-suite elapsed time, throughput and setup/teardown as well. Follow the [development method](../policy/DEVELOPMENT_METHOD.md#performance-and-verification-obligations).

## 10. Future extension (accelerated scenario execution, #296)

Fast scenario execution is a product requirement. Issue #296 tracks an [accelerated execution design direction](../design/accelerated-scenario-execution.md) whose mechanisms are **candidates, not accepted contracts**; nothing here implements or advertises distributed virtual time. What this work leaves in place, and what it does not:

| Mechanism | Status for a possible #296 |
|---|---|
| Per-owner `TimeSource` (no process-global clock) | Reusable: independent environments with distinct clocks need exactly this ownership |
| Waits that receive the lock they wait on | Reusable: a time controlled from outside can wake any waiter at its deadline |
| `ManualTimeSource`, `ManualExecutor`, `awaitWaiter*` | Test-only: they decide advancement in the test thread. Externally driven logical time and coordinated advancement across Java, backends and participants (a participant protocol, quiescence detection with pending messages, real watchdogs alongside) would be a new design and are not built |
| Go synctest bubbles and `Spec.Network` | Test-only: a bubble cannot contain a real process or socket, and says nothing about a real client's timers |
| Explicit completion events | Reusable: acceleration also needs "this participant is quiescent", not silence |

Black-box testing of unmodified systems under test through their existing Kafka protocol boundary remains a first-class objective; any acceleration mechanism is judged against it, and conventional real-time execution stays a first-class mode. A mechanism may be rejected after investigation; the speed objective remains.
