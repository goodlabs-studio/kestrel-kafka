# Proposal: what an observation window is for

Status: **proposed, not decided.** It changes what an actor may do with a declared `ReadValuesWindow`, a field of the versioned `kestrel.remote.v1` surface (ADR-0017, Experimental), so it is the owners' decision, not an implementation detail. Nothing here is implemented. It exists because a measurement found the cost; the numbers below are the evidence.

## The problem

`ReadValuesWindow(partition, isolation, values, durationMillis, optionalValues, logWitness, topic)` is declared by about two dozen recipe steps of the catalogue (26 windows across the 119 definitions the consumer's suite instantiates). Its only implementation, the Go actor (`readValuesWindow`) of the one consumer that runs the catalogue, reads the partition **until the window's full duration has passed**: it checks after every poll that nothing unexpected or duplicated has arrived, and compares the complete list with `values` when the window closes. It never returns earlier, even when every expected value was read in the first second.

The recipes' own comments say what some of the windows are for: "wait for actual data visibility before advancing" (`produce.acknowledgment-modes`). Others are deliberate: a four-second window for a read-committed reader behind an aborted transaction, which shows that a record stays invisible.

## What it costs

CI run 117 of the consumer's protocol suite (a 42-minute workflow where earlier runs took 16 to 19) and a local reproduction of its longest test (`produce.acknowledgment-modes`: 80.6 s of workload locally, an 81 s span of events on CI) put the cost in numbers:

| | Declared window time across the 119 catalogue definitions run | Share |
| --- | --- | --- |
| windows that name a backend log witness (`logWitness` set) | 332 s | 78 % |
| windows that name none | 91 s | 22 % |
| of which 20 s or longer | 15 windows, 370 s | 87 % |

The longest tests of the suite end in these windows: `produce.acknowledgment-modes` runs four windows of 20 s (80 s of an 87 s test), the topic-authorization and leaders-moving recipes two of 30 s each (60 s of a 66 s test). They are not idle: the actor polls throughout, so the time cannot be told from work in a trace.

## Why this is not a quiet-window problem

KESTREL already says an absence check is "a snapshot, not a future negative observation" (`portable-workload-contract.md`, `CheckConsumerErrors`): a timer can show only that nothing arrived *yet*. Where a window names a **log witness**, the evidence for "nothing else was written" is not the window at all: the actor's client read is compared with the backend's own complete view of the log, read afterwards (`verifyLogObservations`, and the recipe's `LogValuesOracle`/`StateInvariantOracle`). An extra record written after the actor stopped reading makes the two differ, and the run fails on the witness. So for a window that names a witness the elapsed time adds nothing the witness does not already give.

For a window that names **no** witness the time may be the observation (the four-second read-committed windows are), and it must stay.

## Options

1. **Leave it** and rely on concurrency to hide it. Cheapest, and what a consumer can do alone (the consumer's suite now runs these tests in parallel); the time is still spent, once per run, per consumer, and every new recipe that copies a long window adds to it.
2. **Let a witnessed window end when it is complete.** An actor that has read exactly the required values, and has a witness declared, returns; the oracles judge as before. Needs a decision on the contract text and, because the declaration alone must say which kind a window is, one additive field.
3. **Declare the intent.** Add an optional `completion` to `ActorReadValuesWindow` (`FULL_WINDOW`, the default and today's behaviour, or `WHEN_COMPLETE`), and mark the recipes whose window is a visibility wait. Additive and wire-compatible (an old actor reads the default); every recipe's choice is reviewed on its own.

Recommended: option 3, because it keeps today's behaviour for every existing definition and makes the intent of each window explicit and reviewable, which option 2 would leave to an inference from `logWitness`.

## What must hold for any option

- **No weaker evidence.** For a window that completes early, a deliberate fault (an extra record produced after the actor stopped reading) must make the run fail **on the witness comparison**; a mutation test that shows it, as the project requires of every negative assertion ([AI workflow, section 5](../development/ai-workflow.md)).
- **No change for a window that does not declare it.** `FULL_WINDOW` stays the default; the catalogue's content digests change only for recipes that opt in, and a consumer pinned to an older digest keeps running the old window.
- **Bounded either way.** A window that never completes still ends at its duration and fails, never hangs.
- **Documented.** The semantics of `ReadValuesWindow` are, today, only the behaviour of its one implementation; they should be written in `portable-workload-contract.md` whichever option is chosen.

## Not decided here

Which recipes' windows are visibility waits is a review of each recipe's intent and belongs to the recipes' owners; the table above only bounds what is at stake (332 s of declared time in the windows that name a witness). No recipe, definition digest or wire field changes with this document.
