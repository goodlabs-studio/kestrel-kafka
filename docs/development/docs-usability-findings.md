# Usability findings from writing the developer guide

Writing the [Java quickstart](../guide/getting-started/java.md) and the [remote quickstart](../guide/getting-started/remote.md)
against the real, current APIs exposed the points below. They are findings, not changes: no public contract was altered
for the documentation (#267). Each has a concrete example and a suggested direction, for a reviewed API decision
([API design policy](../policy/API_DESIGN.md)).

**Tracking.** Finding 6 is tracked by #122 and #263 (pinned distribution and release sequencing) and finding 8 belongs to #54 (the supported out-of-process consumer path). Findings 1 to 5 (Java author ergonomics) and 7 (publishing the Go bindings) have no issue of their own yet; when one is filed, replace this note with its number. Until then this page is their record, and it holds no decision: any change needs a reviewed API decision.

## Java consumer API

1. **A passing assertion takes about forty lines.** The example's protocol assertion is an anonymous
   `ProtocolAssertion` that implements `name()`, `requires()` and `evaluate(...)`, repeats its own name in the pass and
   fail results, and re-derives a trace query by hand (`filter(FaultApplied.class::isInstance).map(...cast)`).
   *Suggestion:* static factories for the common judgements (a fault applied n times, a request observed at least n
   times, an event caused by another), which also carry their own capability requirements, so an author cannot forget
   to declare one.
2. **The application assertion casts an untyped workload result.** `ApplicationAssertion.evaluate(trace, workload)`
   receives a `WorkloadObservations` and the example casts it (`(Acknowledgments) workload`). A wrong cast fails at run
   time. *Suggestion:* a type parameter tying the `WorkloadDriver`'s result to the assertion, or a typed accessor.
3. **`Scenario` has a positional constructor with an unexplained empty set.** `new Scenario(name, SPEC, Set.of(), steps,
   assertions, deadline)`: the `Set.of()` is `requirements` (additional capability requirements; what steps and
   assertions need is derived). A reader meeting it in an example cannot tell what it is. *Suggestion:* a builder, or an
   overload without it.
4. **The first Produce request is selected through a three-part value object.** `RequestSelector.of(PRODUCE, "orders",
   0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION))` is precise but is the first thing every fault example
   needs. *Suggestion:* a named convenience such as "the nth Produce to this partition".
5. **Public types a test author needs live across eight packages** (`domain.assertion`, `domain.capability`,
   `domain.cluster`, `domain.fault`, `domain.outcome`, `domain.scenario`, `domain.event`, `application.port.out`), and
   `WorkloadDriver` sits in a package named for a port. The quickstart's import block is 40 lines. *Suggestion:* a
   small facade package for the author-facing vocabulary.

## Getting KESTREL

6. **There is no way to depend on KESTREL without a pin.** A quickstart must begin with obtaining an archive, a
   version and a SHA-256, and run a shell script before Gradle can resolve anything (`-Pkestrel.staging`,
   `-Pkestrel.version`). This is by design until publication ([pinned consumption](pinned-consumption.md)), but it is
   the largest obstacle in the first ten minutes. *Suggestion:* when a storage location for pins is decided, a
   one-command fetch that prints the two `-P` values.
7. **A Go consumer must generate or vendor the `kestrel.remote.v1` bindings.** The committed `remotev1` package is
   inside this repository's module. A Go test in another repository has to generate its own from `remote.proto` (or
   vendor the directory). *Suggestion:* decide whether the bindings are published as a Go module; until then the guide
   says to generate them.
8. **The remote host's classpath is assembled by hand outside Gradle.** From a pin, a non-Gradle consumer builds a
   `-cp` of four jars. *Suggestion:* a single runnable host artifact in the pin with its main class in the manifest.

## Documentation tooling

9. **Fences that are included snippets cannot carry a title in the Markdown source of every viewer.** The guide's
   source reads best on the built site, where each block is titled with the file and region it comes from; a plain
   Markdown viewer shows only the include line. This is the cost of single-source examples.
