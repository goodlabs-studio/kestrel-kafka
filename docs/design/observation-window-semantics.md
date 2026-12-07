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

## Three kinds of completion, and what a window may not do

Establishing that something happened and establishing that something did not happen are different obligations, and one early-completion rule cannot serve both. A window therefore has to say which it is:

| Completion | The window ends when | Fits |
| --- | --- | --- |
| Eventual satisfaction | the expected values have been read, exactly | a wait for visibility before the recipe advances |
| Bounded observation | its time is up, or at once on a violation | showing that something stays absent (a record behind an aborted transaction) |
| Authoritative completion | an independently justified boundary shows that no further relevant write can land | an absence or exactness obligation that should not cost a fixed time |

Rules, whichever representation is chosen: a bounded observation never succeeds early because nothing has appeared; exact-sequence and cardinality obligations, duplicate detection and every negative observation are kept; reaching the current high watermark alone is not a boundary (a delayed or retried write can still arrive); and `FULL_WINDOW` stays the default, so nothing changes for a definition that does not opt in.

## Which catalogue windows could end earlier

A static read of every window of 10 s or longer in the catalogue recipes (intent, what is still in flight when the window opens, where the independent witness is taken). It has not been executed, and it is the recipe owners' to confirm.

| Class | Windows (declared time) | What the read found |
| --- | --- | --- |
| Eventual satisfaction | 17 windows, about 400 s declared: transaction.abortable, the abort-after window of the atomic recipe, the metadata-continuation pair, the native-producer helper (6 windows of 30 s), the outage ACKS loop and its final window, the plain-epoch, raw-disconnect and replicas windows | every write is acknowledged or terminally failed client-side and the writers are closed before the window opens, so no write is in flight; the named witness exists independently of the window |
| Bounded observation | none at 10 s or longer. Every window of 3 to 6 s that shows an absence (`NoCommittedRecords`, a read behind an aborted or uncommitted transaction) | these must stay as they are, and none of them is long |
| Authoritative completion needed | the atomic recipe's leader, coordinator and unique-producer-id windows, 120 s declared | their required values depend on the transaction's outcome (commit or abort), so "exactly the expected values" is not defined until the outcome is known; a boundary would have to include that the transaction's markers are complete |

Two things this changes in what the proposal claimed earlier:

- In most of the long recipes the named log witness is taken **before** the window, at a quiescent checkpoint, so the window is an extra read after the witness, not the evidence for the absence. That strengthens the case for a declared completion, and it also means the claim above that a witnessed window's time "adds nothing" holds only where nothing can still be written; a mutation test must show that, per recipe.
- Realizable savings are smaller than declared time. The figures are aggregate declared seconds; the suite runs three tests at once, so wall-clock saved is roughly a third of aggregate, less the second or two each window still needs to see its values. A measured figure needs the implementation.

Unverified in the read, to settle with the owners before anything is built: whether the atomic recipes' settle and recover actions already guarantee marker completion before their window, and the raw-disconnect and plain-epoch classifications, which rest on "optional values stay optional and nothing is held".

## Not decided here

Whether to add `completion` to `ActorReadValuesWindow`, how the three kinds are represented on the Java and the remote surfaces, and each recipe's choice. No recipe, definition digest or wire field changes with this document.
