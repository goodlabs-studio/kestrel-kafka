<p align="center">
  <img src="assets/kestrel-logo.svg" alt="KESTREL logo" width="180" />
</p>

# KESTREL: test how your Kafka application behaves when Kafka misbehaves

KESTREL lets you test how a **Kafka client or application** behaves under *controlled* Kafka protocol failures and
recovery conditions, and judge the result from recorded evidence. You run your unmodified producer or consumer against
a cluster whose behaviour you script: answer the first Produce request with a retriable error, then check that your
producer retried, that the sends were acknowledged, and that the cluster saw the requests you expected. Add exact log witnesses
when your claim is about durable record contents.

!!! warning "Experimental"
    KESTREL is pre-1.0 and experimental. Consume a verified [release archive](RELEASING.md) or a development pin;
    it is not published to Maven Central. The remote API (`kestrel.remote.v1`) is an accepted experimental contract:
    its wire may still change by a reviewed decision, and its host is included in the distribution. The backends implement capability-scoped faults, holds, witnesses
    and cluster changes, with guide examples at several levels of complexity. [What can I test?](guide/what-can-i-test.md)
    says exactly which. See [system verification](development/system-verification.md) for determinism guarantees and verification boundaries.

## Start here

| I want to... | Go to |
|---|---|
| know which Kafka failures and recoveries I can test | [What can I test?](guide/what-can-i-test.md) |
| run my first resilience test from Java and JUnit | [Quickstart: Java and JUnit](guide/getting-started/java.md) |
| drive KESTREL from another language, out of process | [Quickstart: remote control](guide/getting-started/remote.md) |
| copy a tested scenario for a problem I have | [Testing recipes](guide/recipes/index.md) |
| understand how KESTREL works and choose an execution model | [The programming model](guide/concepts/index.md) |
| drive my own harness | [Imperative cluster control](guide/using/imperative.md) |
| reuse an existing scenario | [Use the scenario catalogue](guide/using/catalogue.md) |
| execute declared actors from Java | [Managed actor execution](guide/using/managed-actors.md) |
| look up a class, method or message | [API reference](reference/index.md) |

## Why use it, and how it differs from a real cluster

* **Deterministic faults.** A real cluster fails when it likes. KESTREL fails the exact request you name (for example,
  the first Produce for `orders-0`), instead of waiting for a flaky network. This controls the selected fault, not
  the operating system, client retries or the timing of external network traffic.
* **Evidence, not hope.** Every run records what the cluster received and did. A test asserts that the fault was
  actually applied and that the client sent the requests it should have, not only that "nothing crashed".
* **No false passes.** Only `Passed` is success. A scenario the backend cannot run is `Unsupported`, never a quiet
  pass.
* **Your real client.** The application under test is an ordinary Kafka client. KESTREL changes the cluster, not your
  code.

The reusable catalogue and portable definitions share one execution and evidence engine across Java and remote consumers.
Choose a managed actor executor for supported Java workloads, an external workload binding for your own clients
and interventions, or imperative control for a caller-owned experiment. See [the programming model](guide/concepts/index.md).

A real Kafka cluster remains the place to learn how Kafka itself behaves. KESTREL has two backends. The packaged one is a Kafka
*protocol simulator* ([kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake)): it shows how your client
reacts to the responses a cluster could give, not whether a real broker would give them. The other runs real Apache
Kafka behind a protocol-aware interposer ([Running against real Apache Kafka](guide/real-kafka-backend.md)). The
[fidelity catalogue](conformance/fidelity-catalogue.tsv) records the exact scenario variants, releases, clients
and evidence for comparisons against real Kafka. Backend support and reusable scenario availability do not establish
real-Kafka conformance.

## What kinds of tests it enables

* A producer must recover from a retriable error and obtain acknowledgements for its sends; a producer that does not must fail the
  test. ([Recipe](guide/recipes/producer-recovers.md), [negative recipe](guide/recipes/producer-does-not-recover.md))
* A fault must be proven to have fired, and the client's follow-up requests proven to have happened.
  ([Recipe](guide/recipes/verify-fault-applied.md))
* A scenario the backend cannot run must say so. ([Recipe](guide/recipes/unsupported-capabilities.md))
* The same scenario must be runnable from a non-JVM test harness. ([Recipe](guide/recipes/remote-scenario.md))

More categories (consumer groups, offsets, transactions, connection disruption) have worked examples or are listed with their coverage limits
in [What can I test?](guide/what-can-i-test.md).

## How this site is organised

The guide above is written for people testing an application. Behind it:

* the [API reference](reference/index.md) is generated from the Java source and the `.proto` schemas on every build;
* the [Contributing and internal](ARCHITECTURE.md) section holds the architecture, the accepted decisions
  ([ADR index](adr/README.md)), the backend SPI, the remote host, the internal sidecar protocol and the maintainers'
  documents.

Every code sample in the guide is extracted from a source file that CI compiles and runs; a reference shows the source
*as it is*, and says nothing about whether a contract is accepted or how much is implemented. That is stated only by
the [ADR index](adr/README.md): each ADR has a decision status and, separately, an implementation status.
