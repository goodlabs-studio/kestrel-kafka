---
description: Test Kafka producer retries, consumer recovery, transactions and protocol faults with KESTREL, a programmable Kafka testing framework by GoodLabs Studio.
---

# Kafka resilience testing with KESTREL

<div class="kestrel-hero" markdown="1">

![KESTREL logo](assets/kestrel-logo.svg)

KESTREL helps you test how Kafka clients, proxies and applications behave under normal conditions and failures. Run reusable experiments or create your own with programmable Kafka clusters, controlled protocol faults and evidence-based assertions.

</div>

A [GoodLabs Studio](https://goodlabs.studio) project.

[Install KESTREL](guide/getting-started/install.md){ .md-button .md-button--primary }
[Run a resilience test](guide/getting-started/java.md){ .md-button }
[Reuse a catalogue experiment](guide/using/catalogue.md){ .md-button }

## Start here

1. **[Install KESTREL](guide/getting-started/install.md):** pin a verified distribution and confirm it works.
2. **[Run a resilience test](guide/getting-started/java.md):** start an isolated cluster, inject a controlled fault and verify recovery. Prefer another language? Use [remote control](guide/getting-started/remote.md).
3. **[Reuse a catalogue experiment](guide/using/catalogue.md):** discover, configure and run an existing behavioral specification.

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
| Reuse a standard Kafka experiment | [Scenario catalogue](guide/using/catalogue.md) |
| Test your own client, proxy or application | [External workloads](guide/using/external-harness.md) |
| Add application-specific checks, or change an experiment deliberately | [Compose experiments](guide/using/consumer-workflows.md#compose-with-your-own-checks-and-change-an-experiment-deliberately) |
| Write a reusable experiment | [Portable scenarios](guide/recipes/portable-scenarios.md) |
| Control a cluster directly in your existing tests | [Imperative cluster control](guide/using/imperative.md) |

The [programming model](guide/concepts/index.md) explains who owns the cluster, workload, orchestration and verdict. The [API reference](reference/index.md) provides exact Java signatures and remote message definitions.

## How a test works

1. Choose a cluster and the Kafka behavior you want to exercise.
2. Run an ordinary Kafka client against the cluster's bootstrap servers.
3. Coordinate faults or cluster changes at explicit request phases or workload boundaries.
4. Check client observations, recorded protocol events and independent state witnesses appropriate to your claim.

When KESTREL runs a scenario, only `Passed` is success. Your harness still owns any additional application-specific assertions. Controlled fault selection does not virtualize client scheduling or network delivery.

## Choose a backend

- **kfake:** packaged Kafka protocol simulator; no Docker or full Kafka deployment needed for the quickstarts.
- **Apache Kafka:** [real single-broker backend](guide/real-kafka-backend.md) behind a protocol-aware interposer, with a restricted capability set.

KESTREL complements real-Kafka integration, compatibility and performance testing. A supported fault or listed scenario is not proof of real-Kafka conformance.

!!! note "Experimental, pre-1.0"
    This site describes the source revision it was built from; use a verified [pinned distribution](development/pinned-consumption.md) and matching docs for your release. KESTREL is not published to Maven Central; the remote API is experimental and may change. The optional managed Kafka actor adapter is a source module, not a distributed artifact, so with the published artifacts catalogue experiments run through an external workload that you drive, and the readback a definition requires is not yet enforced by KESTREL (see the [catalogue guide](guide/using/catalogue.md#discover-bind-and-run-from-java)).

[Source and issues](https://github.com/goodlabs-studio/kestrel-kafka) · [Architecture decisions](adr/README.md).
