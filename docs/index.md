<p align="center">
  <img src="assets/kestrel-logo.svg" alt="KESTREL logo" width="180" />
</p>

# KESTREL: Repeatable Kafka behavioral and resilience testing

KESTREL is a general-purpose framework and reusable scenario library for repeatable, evidence-based testing of Kafka
clients, proxies and applications.

It provides programmable Kafka test environments, controlled protocol faults, workload coordination and independent
verification of Kafka behavior. Developers can reuse existing behavioral experiments, compose them with
application-specific checks or author their own scenarios.

Rather than relying on uncontrolled failure timing or API-level mocks, KESTREL exercises native Kafka protocol
interactions and verifies their consequences using recorded protocol evidence, client observations and independent
cluster-state witnesses. It complements conventional integration, compatibility and performance testing.

!!! warning "Experimental"
    KESTREL is pre-1.0 and experimental. Consume a verified [release archive](RELEASING.md) or a development pin;
    it is not published to Maven Central. The remote API (`kestrel.remote.v1`) is an accepted experimental contract:
    its wire may still change by a reviewed decision, and its host is included in the distribution. The backends implement capability-scoped faults, holds, witnesses
    and cluster changes, with guide examples at several levels of complexity. [What can I test?](guide/what-can-i-test.md)
    says exactly which. See [system verification](development/system-verification.md) for determinism guarantees and verification boundaries.

## Start here

| I want to... | Go to |
|---|---|
| get started with Java and JUnit | [Quickstart: Java and JUnit](guide/getting-started/java.md) |
| get started with remote control, from any language | [Quickstart: remote control](guide/getting-started/remote.md) |
| discover and use catalogue scenarios | [Use the scenario catalogue](guide/using/catalogue.md), then [browse the catalogue](generated/inventory/catalogue.md) |
| author portable scenarios | [Author and share a portable scenario](guide/recipes/portable-scenarios.md) |
| understand capabilities, evidence and outcomes | [Capabilities and fidelity](guide/concepts/capabilities.md), [observations and evidence](guide/concepts/evidence.md), [assertions and outcomes](guide/concepts/outcomes.md) |

More entry points: [What can I test?](guide/what-can-i-test.md) for verified behavior and limitations; the
[programming model](guide/concepts/index.md); [imperative cluster control](guide/using/imperative.md) for your own
harness; [managed actor execution](guide/using/managed-actors.md); copyable [testing recipes](guide/recipes/index.md);
and the [API reference](reference/index.md).

## Why use it

* **Reusable behavioral experiments.** A versioned scenario catalogue and portable definitions share one execution and
  evidence engine across Java and remote consumers. Reuse an experiment, compose it with your own checks, or author a
  new one.
* **Evidence, not hope.** Every run records what the cluster received and did. A test asserts that the expected
  requests occurred and, where a fault is injected, that it was actually applied, not only that "nothing crashed".
* **Deterministic faults.** A real cluster fails when it likes. KESTREL fails the exact request you name (for example,
  the first Produce for `orders-0`), instead of waiting for a flaky network. This controls the selected fault, not
  the operating system, client retries or the timing of external network traffic.
* **No false passes.** Only `Passed` is success. A scenario the backend cannot run is `Unsupported`, never a quiet
  pass.
* **Your real client.** The application under test is an ordinary Kafka client. KESTREL changes the cluster, not your
  code.

Choose a managed actor executor for supported Java workloads, an external workload binding for your own clients and
interventions, or imperative control for a caller-owned experiment. See [the programming model](guide/concepts/index.md).

## A worked example: recovery from a retriable error

You run your unmodified producer or consumer against a cluster whose behaviour you script: answer the first Produce
request with a retriable error, then check that your producer retried, that the sends were acknowledged, and that the
cluster saw the requests you expected. Add exact log witnesses when your claim is about durable record contents.
([Recipe](guide/recipes/producer-recovers.md), [negative recipe](guide/recipes/producer-does-not-recover.md))

Failures are one use, not the only one. KESTREL also supports **normal Kafka behavioral experiments**: a fault-free
baseline such as acknowledged durability or committed-versus-aborted transaction visibility is judged from the same
recorded evidence and witnesses, and is the reference against which a failure scenario is read. A fault must be proven
to have fired and the client's follow-up requests proven to have happened
([recipe](guide/recipes/verify-fault-applied.md)); a scenario the backend cannot run must say so
([recipe](guide/recipes/unsupported-capabilities.md)); and the same scenario must be runnable from a non-JVM harness
([recipe](guide/recipes/remote-scenario.md)). Other categories (consumer groups, offsets, transactions, connection
disruption) have worked examples or are listed with their coverage limits in
[What can I test?](guide/what-can-i-test.md).

## Backends and real Kafka

A real Kafka cluster remains the place to learn how Kafka itself behaves. KESTREL has two backends. The packaged one is a Kafka
*protocol simulator* ([kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake)): it shows how your client
reacts to the responses a cluster could give, not whether a real broker would give them.

The other runs real Apache Kafka behind a protocol-aware interposer ([Running against real Apache Kafka](guide/real-kafka-backend.md)).
It is a **single-broker** backend, with managed (Docker) or external provisioning and a restricted capability set;
multi-broker execution through it is not implemented, and a scenario that needs a capability it does not advertise is
refused `Unsupported`. The [fidelity catalogue](conformance/fidelity-catalogue.tsv) records the exact scenario variants,
releases, clients and evidence for comparisons against real Kafka. Backend support and reusable scenario availability do
not establish real-Kafka conformance.

## How this site is organised

The guide above is written for people testing an application. Behind it:

* the [API reference](reference/index.md) is generated from the Java source and the `.proto` schemas on every build;
* the [Contributing and internal](ARCHITECTURE.md) section holds the architecture, the accepted decisions
  ([ADR index](adr/README.md)), the backend SPI, the remote host, the internal sidecar protocol and the maintainers'
  documents.

Every code sample in the guide is extracted from a source file that CI compiles and runs; a reference shows the source
*as it is*, and says nothing about whether a contract is accepted or how much is implemented. That is stated only by
the [ADR index](adr/README.md): each ADR has a decision status and, separately, an implementation status.
