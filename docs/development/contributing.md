---
description: How to contribute to KESTREL: prerequisites, build and test commands, behavior-driven development, accepted decisions, documentation and conventions.
---

# Contributing to KESTREL

Contributions of reproducible Kafka failure cases, recovery invariants, client compatibility tests, scenarios and backend conformance tests are especially welcome. This page is the human entry point; the authoritative detail is linked, not repeated.

## Prerequisites

Java 17, the Gradle wrapper (`./gradlew`) and Go (the version in [go.mod](../../kestrel-backends/kfake/go.mod)). Building the documentation also needs Python 3.9 or later ([documentation build](../../kestrel-docs/README.md)). A consumer of a pinned distribution needs none of this: see [Install KESTREL](../guide/getting-started/install.md).

## Build and test

```sh
./gradlew checkFast                         # or checkBackend, checkRemote: tiers, chosen by the behavior you changed
./gradlew build -Pkestrel.verify.fresh      # before asking for review
./gradlew :kestrel-dist:verifyDistribution  # for distribution, protocol or release changes
./gradlew docs                              # when you change documentation
```

Use targeted verification while you work (a tier, a module or a `--tests` filter). On Windows the pin tasks may need `-Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe`. Read the [runbook](runbook.md) before constructing build, pin or integration procedures, and [build performance](build-performance.md) for how results are reused. `./gradlew spotlessApply` repairs source license headers.

## Define behavior first

KESTREL follows behavior-driven development ([development method](../policy/DEVELOPMENT_METHOD.md)): write the observable acceptance criteria, then failing tests, then the implementation, then refactor. Assert on recorded evidence, not on test-thread scheduling, and control time and asynchronous execution instead of sleeping ([deterministic tests](test-determinism.md)). Never weaken an assertion or turn a non-passing outcome into a pass to make a test green.

Fast tests of consumers' real implementations are a product requirement, not merely an internal build optimization. When contributing or changing a scenario, justify each wait, preserve semantic timing and required evidence, and record comparable performance measurements for performance-sensitive work. Follow the [performance and verification obligations](../policy/DEVELOPMENT_METHOD.md#performance-and-verification-obligations) rather than replicating generic Kafka conformance in consumer suites.

## Decisions are authoritative

Accepted [architecture decisions](../adr/README.md) are binding. A change that conflicts with one needs a new or amended decision, reviewed by the owners, not a quiet code change. Ownership and dependency rules are in the [architecture policy](../policy/ARCHITECTURE.md), and public API changes follow the [API design policy](../policy/API_DESIGN.md).

## Documentation is part of the change

Update the affected ADR status, contract and developer documentation together with the code. Examples shown in guides come from tests that CI compiles and runs; edit the test, not a copy. Do not add support matrices, implementation inventories or progress counts: availability is derived from executable contracts and unfinished work lives in issues.

## Contribute a scenario or a backend

* **A scenario:** [author and share a portable scenario](../guide/recipes/portable-scenarios.md), or [use the catalogue](../guide/using/catalogue.md) to see what exists first.
* **A backend:** [the backend SPI and adapters](../reference/backend-spi.md) and the backend contract suite define what a backend must provide and prove.

## Conventions

* Branches are named `<issue-number>-<slug>`.
* Commits use [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `docs:`, `chore:`) with `Refs #<n>` or `Closes #<n>` as a footer; release automation reads them.
* A pull request's title is a Conventional Commit subject, which becomes the squash commit; CI checks it.
* AI-assisted contributions follow the [AI-assisted workflow](ai-workflow.md).
