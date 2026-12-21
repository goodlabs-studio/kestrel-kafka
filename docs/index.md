---
description: Test Kafka producer retries, consumer recovery, transactions and protocol faults in fast CI with KESTREL, a programmable Kafka testing framework by GoodLabs Studio.
---

# Kafka resilience testing with KESTREL

<div class="kestrel-hero" markdown="1">

![KESTREL logo](assets/kestrel-logo.svg)

KESTREL helps you test how Kafka clients, proxies and applications behave under normal conditions and failures. Run reusable experiments or create your own with programmable Kafka clusters, controlled protocol faults and evidence-based assertions. KESTREL aims to make extensive testing of real implementations practical in routine CI, not just a few expensive real-cluster scenarios.

</div>

A [GoodLabs Studio](https://goodlabs.studio) project.

[Install KESTREL](guide/getting-started/install.md){ .md-button .md-button--primary }
[Java quickstart](guide/getting-started/java.md){ .md-button }
[Reuse a catalogue experiment](guide/using/catalogue.md){ .md-button }

## Start here

1. **[Install KESTREL](guide/getting-started/install.md):** pin a verified distribution and confirm it works.
2. **Run a managed catalogue experiment:** follow the [Java quickstart](guide/getting-started/java.md) or the [remote quickstart](guide/getting-started/remote.md) to run a revision with the optional executor and inspect its verdict.
3. **Bind your own implementation:** use the [consumer workflows](guide/using/consumer-workflows.md#test-your-own-implementation) to test your actual application while KESTREL owns the experiment sequence and generic Kafka verdict.

When a result is not what you expect, see [troubleshooting and reading results](guide/troubleshooting.md).

## What would you like to test?

<div class="grid cards" markdown="1">

- **Producer retries and idempotence**

    Lose a Produce acknowledgement after the write applies; check recovery and the partition high watermark. For exact retry and log evidence, use the catalogue.

    [Lost acknowledgement recipe](guide/recipes/lost-acknowledgement.md)

- **Consumer groups and offsets**

    Exercise consumer recovery and coordination under controlled disruptions.

    [Group recovery recipe](guide/recipes/group-recovery.md)

- **Transaction visibility**

    Check how open, committed and aborted transactions affect the last stable offset.

    [Transaction witness recipe](guide/recipes/transaction-witness.md)

- **Your own failure scenario**

    Select protocol requests, arm faults, coordinate workloads and assert what happened.

    [Write a scenario](guide/using/scenarios.md)

</div>

[Explore testing recipes](guide/what-can-i-test.md) and learn how to check support for your execution target.

## Choose a testing workflow

| If you want to… | Start here |
|---|---|
| Reuse a standard Kafka experiment without workload code | [Scenario catalogue](guide/using/catalogue.md) and [managed execution](guide/using/managed-actors.md) |
| Test your own client, proxy or application | [Java binding](guide/using/consumer-workflows.md#test-your-own-implementation) or [remote binding](guide/getting-started/remote.md#bind-your-own-implementation) |
| Add application-specific checks, or change an experiment deliberately | [Compose experiments](guide/using/consumer-workflows.md#compose-with-your-own-checks-and-change-an-experiment-deliberately) |
| Write a reusable experiment | [Portable authoring](guide/using/consumer-workflows.md#author-an-experiment-with-stable-action-ids) |
| Own workload sequencing yourself (advanced) | [External workloads](guide/using/external-harness.md) or [native Java workloads](guide/using/scenarios.md) |
| Control a cluster directly in your existing tests | [Imperative cluster control](guide/using/imperative.md) |

The [programming model](guide/concepts/index.md) explains who owns the cluster, workload, orchestration and verdict. The [API reference](reference/index.md) provides exact Java signatures and remote message definitions.

## How a test works

1. Select or author a behavioral definition, bind its inputs and choose the target and workload binding.
2. Preflight the execution request; unsupported capabilities or operations are refused explicitly.
3. Run an ordinary Kafka client against the cluster's bootstrap servers. In managed and consumer-bound runs KESTREL invokes the operations, coordinates faults and captures independent witnesses.
4. Read the canonical outcome and evidence, including actual client observations, protocol events and state witnesses appropriate to the declared obligations.

When KESTREL runs a scenario, only `Passed` is success. Your harness still owns any additional application-specific assertions. Controlled fault selection does not virtualize client scheduling or network delivery.

## Choose a backend

- **kfake:** packaged Kafka protocol simulator; no Docker or full Kafka deployment needed for the quickstarts.
- **Apache Kafka:** [real single-broker backend](guide/real-kafka-backend.md) behind a protocol-aware interposer, with a restricted capability set.

KESTREL owns simulator conformance against real Kafka; your test owns its real implementation and product-specific assertions. Qualify fidelity for the configuration under test, not from scenario availability. [Run many scenarios efficiently](guide/using/efficient-hosts.md) explains current performance techniques and limits. Virtual-time execution is a future product direction, not current support. Real Kafka remains necessary for deployment, compatibility and performance risks outside the qualified simulation.

!!! note "Experimental, pre-1.0"
    This site describes the source revision it was built from; use a verified [pinned distribution](development/pinned-consumption.md) and matching docs for your release. KESTREL is not published to Maven Central; the remote API is experimental and may change. The distribution built from this source includes the optional managed executor, runnable host and version-aligned Go binding modules. KESTREL judges required client readback as part of the definition, independently of backend witnesses. A listed definition or a preflight admission is not qualification; see the [catalogue guide](guide/using/catalogue.md#what-discovery-does-and-does-not-tell-you).

[Source and issues](https://github.com/goodlabs-studio/kestrel-kafka) · [Architecture decisions](adr/README.md).
