# simulator-conformance

Placeholder. Will compare externally observable outcomes of the same scenario against a real Kafka cluster and a simulator, using semantic invariants rather than exact traces. Real Kafka remains the reference for protocol-visible behavior.

What is compared, what a run records and the initial matrix (every cell `not run`) are defined in [ADR-0009](../../docs/adr/0009-conformance-contract.md). No harness exists, on purpose: executable conformance needs the production backend, control protocol and scenario runner (#35, #36, #37, #38), and a harness built on the experimental spike broker would test the wrong implementation. Real-Kafka runs will be opt-in and never part of ordinary CI (#26).
