# KESTREL Development Method

**Status:** Normative project policy  
**Method:** Behavior-Driven Development (BDD), implemented with the repository's existing test tools.

## BDD is the default

For each behavior change, establish **observable acceptance scenarios before implementation**. Write them in Given/When/Then form, or an equivalently unambiguous structure:

- **Given:** initial state, supported capabilities, identities, and relevant preconditions.
- **When:** consumer action, scenario step, protocol event, or injected fault.
- **Then:** observable effects, outcome classification, trace/evidence obligations, and forbidden effects.

Example: *Given* a backend does not advertise a required capability; *when* a scenario requests it; *then* execution is explicitly refused and is never reported as Passed.

BDD is a **design and verification method**, not a requirement to adopt Cucumber or a new DSL. Prefer executable tests in existing Java/JUnit and Go tooling, with readable scenario names and explicit assertions. Avoid testing only internal methods when a public contract can be exercised.

## Behavior coverage

For a changed contract, cover as applicable:

- Success and recovery paths; rejection, timeout, cancellation, and cleanup paths.
- Unsupported capabilities, invalid inputs, unknown or ambiguous evidence, and incompatible variants.
- Concurrency, lifecycle, session isolation, and retry/replay interactions.
- Both semantic outcomes and supporting observations when the behavior depends on evidence.
- Compatibility across the relevant Java, external-control, and backend boundaries, without treating transport details as domain behavior.

A test must not pass on missing evidence or by assuming that a requested fault was actually applied. Use contract tests to protect cross-backend semantics; add integration tests where wiring, real clients, or sidecar lifecycle matter. Real-Kafka conformance must be measured separately rather than inferred from kfake results.

## AI-assisted implementation workflow

1. **Read before changing:** consult these project policies, the architecture and API guidance, relevant accepted ADRs, and existing tests. Treat Proposed ADRs as proposals.
2. **Specify the slice:** define behavioral scenarios and acceptance criteria, including error/unsupported behavior and relevant capability requirements.
3. **Check the whole design:** if public contracts are affected, reconcile the change with the complete API design before coding; do not design an endpoint per issue.
4. **Implement a complete vertical slice:** update contracts, adapters, tests, documentation, and capability declarations together, to the extent required for the behavior.
5. **Verify:** run affected tests and the applicable JVM/Go build and contract checks. Report commands, results, and any unverified areas; never claim CI passed until it has.
6. **Review and merge deliberately:** use PR review to check contract coherence, evidence integrity, architecture rules, and regressions. A previous PR's approval does not authorize another merge.

A complete behaviorally specified task is preferable to mechanical issue fragmentation. Decompose only across real independent contracts, meaningful review boundaries, or verified dependencies. Agents may implement autonomously **within accepted contracts**; unresolved architectural choices must be made explicit rather than guessed.

## Definition of done

A behavior change is done when its scenarios are executable, required positive and negative cases pass, relevant architecture/contract checks pass, observability supports the claimed result, documentation/ADR references are updated (the source comments of a changed public API or schema are true: the generated references are built from them), and implementation status is accurately reported. **Only `Passed` is success**; other outcomes must be classified and handled according to their defined contract, never silently treated as success.

See the [ADR index](../adr/README.md) for the authoritative status of individual decisions.
