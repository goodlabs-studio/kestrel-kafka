# Deterministic tests

How KESTREL's own tests control time and asynchronous execution. The mandatory rule is in `AGENTS.md`; the development process is in [ai-workflow.md](ai-workflow.md); this file is the detail. It governs tests of KESTREL itself. It does not change what a *scenario* may do against a real client: scenarios may legitimately need real time, sockets, scheduling and processes.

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

`studio.goodlabs.kafka.kestrel.application.service.TimeSource` is internal (it sits in an `internal`-classified package; no scenario, capability, wire or public API names it). It offers a monotonic `nanoTime()` and the timed waits the runners use (`awaitNanos(lock, condition, n)`, `timedWait(monitor, n)`, `timedJoin(thread, n)`). The default is the system clock. The waits receive the lock or monitor the caller holds so that an implementation that controls time can wake the waiter at its deadline; like `Condition.awaitNanos`, a wait may return early and callers recompute what is left.

It is owned by the **execution owner**, never global: a `StepScenarioRunner` (`withTimeSource`), a `ClusterOpeningService`, a `SessionFaultLifecycle` and the `ObservedTrace.Signal` a run shares. Two runners with two time sources do not interact. Wall-clock timestamps on events use `java.time.Clock` where a test double stamps them; they are informative only (ADR-0006), and elapsed-time correctness is never derived from wall-clock subtraction.

### The infrastructure (`kestrel-tests:determinism`)

Test-only; nothing published depends on it.

- `ManualTimeSource` implements `TimeSource` for tests.
  - `advance(d)` runs scheduled work, and wakes threads blocked in its waits, **at their own logical deadline** in deadline order, including work the earlier work schedules inside the window. The clock is never moved to the target first. `advance` returns only after each woken waiter has returned from its wait, which orders the wake and nothing the thread does next.
  - Equal deadlines both run once. Their order here is registration order, which is an accident of the class: a test must not depend on it where the production contract gives no order.
  - Cancelled work never runs; a runaway (work rescheduling itself at no delay) fails the advance; a failing task does not stop the others and is reported.
  - `outstanding()` and `close()` report what was scheduled and neither ran nor was cancelled, including threads still waiting.
  - `awaitWaiters(n)` returns when n threads are inside a timed wait, and `awaitWaiterWithDeadline(t)` when one is waiting until exactly `t`. They are states of the system, not durations. Use `awaitWaiterWithDeadline` for a boundary assertion: `awaitWaiters` can be satisfied by an unrelated wait (cleanup after a wrongly early expiry, say) and make "still waiting one nanosecond before the deadline" pass for the wrong reason.
- `ManualExecutor` runs a task only when the test lets it. An interleaving becomes a decision of the test (`advance`, then `runAll`), not a sleep that hopes a thread was slow. It does not replace real concurrency where concurrency is what is under test.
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

`ObservationProbe` is released by the callbacks that change what it is asked about (subscribe, event, error, completion), under one monitor. Its timeout is a real-time watchdog and is never evidence of absence. A contract that asserts absence or an exact count waits for an event that **concludes** the stimulus (the response to the request, the terminal event of the operation) and judges on the complete evidence, never on a sample taken when the client returned: recording a response can trail the client's receipt of it (ADR-0006).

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

- A response is recorded after its write returns, so it can trail the client's receipt. `ObservationTraffic.lastRecordedSequence` therefore reports what was recorded when it was read, and is a lower bound for a stimulus, not a proof that the stimulus has been recorded: do not use it, repeated queries of it, a stable count or a quiet period as completion. Wait for the identified terminal event of the operation, or collect a closed trace.
- Distinguish a **complete bounded observation** from a **live prefix**. Strict causality (`ObservationAsserts.assertOrderAndCausality`) needs a causally complete trace: collect it from the start of the session. A subscription from a rule's arming cursor is a *partial window* (ADR-0006: the cursor is the sequence of `RuleArmed`), so a response in it can name a request observed before it. Validate a window with `assertOrderAndCausalityOfWindow`: gap-free, a missing cause accepted only for an event of a request whose own observation is not in the window, every delivered cause still checked for order and type. Identify the behaviour under test by rule, request and arming identity, never by assuming no other traffic was in flight.
- Virtual time does not establish happens-before or deterministic thread scheduling. Establish the interleaving you claim with a gate, a latch, a `ManualExecutor` or `synctest.Wait()`. A test of a specified interleaving is not a proof of race safety.

## 7. Non-vacuous negative assertions

A negative assertion ("no early release", "nothing recorded before the bound", "no FaultApplied") passes trivially if the fixture cannot record the prohibited event or if it has not arrived yet.

1. Reach quiescence or a concluding event first (`synctest.Wait()`; the response is recorded).
2. Prove the fixture can record the prohibited event: a deliberately flawed double or a temporary production mutation must make the test fail on its own assertion. A skipped or aborted test, a bubble deadlock or a 30-second watchdog is not a clean detection.
3. A mutation that the boundary cannot observe (a check after a wake that fires exactly at the deadline) is an equivalent mutant. Use the mutation that moves the boundary.

## 8. Regression sensitivity

Use the existing infrastructure: `ObservingBackend` with its flaw enums and the `*BitesTest` classes (a flawless double fails nothing, each departure fails something), the Go negative controls (`bash negative-controls.sh` in `kestrel-backends/kfake`), and targeted temporary mutations of production code for temporal tests. Restore every mutation; `git diff` must show only intended changes. No general mutation-testing framework is used.

## 9. Real-time exceptions

Legitimate and individually justified: watchdogs and hang guards; process supervision (`ManagedProcessTest`: a child that must really exit); real TLS and certificate validity; measurements that are the contract (a recorder's real throughput, a client's real reconnect); real Kafka conformance; distribution and consumer-acceptance runs. Where actual elapsed time is part of the contract, measure the operation or the transition, not when the observing thread resumed.

Not legitimate: a sleep that lets a goroutine "get there", a `time.After` that asserts nothing happened, a polling loop where an event exists, a tolerance widened until a flake stops. A test that needs one of these needs an explicit synchronization point first.

No automated scanner rejects `Thread.sleep` or `time.Sleep` wholesale: virtual sleeps inside a bubble, integration timing measurements and watchdogs are all correct. Review catches the rest, and the mutation rule in section 7 is the check that a negative assertion means something.

## 10. Future extension (accelerated scenario execution, #296)

Issue #296 records accelerated consumer scenario execution as a **candidate, not an accepted design**; nothing here implements it, declares a capability for it or commits to it. What this work leaves in place, and what it does not:

| Mechanism | Status for a possible #296 |
|---|---|
| Per-owner `TimeSource` (no process-global clock) | Reusable: independent environments with distinct clocks need exactly this ownership |
| Waits that receive the lock they wait on | Reusable: a time controlled from outside can wake any waiter at its deadline |
| `ManualTimeSource`, `ManualExecutor`, `awaitWaiter*` | Test-only: they decide advancement in the test thread. Externally driven logical time and coordinated advancement across Java, backends and participants (a participant protocol, quiescence detection with pending messages, real watchdogs alongside) would be a new design and are not built |
| Go synctest bubbles and `Spec.Network` | Test-only: a bubble cannot contain a real process or socket, and says nothing about a real client's timers |
| Explicit completion events | Reusable: acceleration also needs "this participant is quiescent", not silence |

Black-box testing of unmodified systems under test through their existing Kafka protocol boundary remains a first-class objective; any acceleration mechanism is judged against it, and conventional real-time execution stays a first-class mode.
