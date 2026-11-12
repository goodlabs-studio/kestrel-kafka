# adapters/compatibility-registry

Driven adapter: the first, in-process implementation of the application's `CompatibilityRegistry` port (ADR-0007). It states what a Kafka target presents from a deliberately small set of facts, each with its source (see `VerifiedCompatibilityRegistry`).

It is not a release database. A fact is added only when a scenario needs it, and what the registry does not state is unknown, never assumed. The facts come from documentation and are not yet confirmed against a real broker; the conformance matrix (#26) is where they are.
