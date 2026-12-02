# ADR-0022 — Consumer API and scenario authoring boundary

Status: **Proposed; not implemented or accepted.**

Context: the workload-v3 candidate passed reported downstream behavioral qualification, but a large portion of Kafka scenarios remain consumer-orchestrated. Existing public Java imports expose internal ports; remote workload declarations are linear and recipe-specific extensions risk duplication. See [consumer API design](../design/consumer-api-redesign.md) and [portable workload contract](../design/portable-workload-contract.md).

Proposed decisions:

- One canonical scenario/evidence engine and consumer-oriented Java surface; Java native and portable types explicit; generated remote bindings sufficient. No mandatory SDK or backend-specific public vocabulary.
- Bound portable definition owns generic Kafka stimulus, workload obligations and oracles. Execution target, native workload binding and product-specific interventions have independent identity and provenance. Catalogue is a definition source, not another runner.
- Concurrent actors, declared synchronization and typed operation/report contracts extend existing checkpoints; product extensions cannot weaken base obligations. Unknown, incomplete, unsupported and unexecuted required actions cannot pass.
- One tracked imperative fault lifecycle, preserving hold lifetime distinct from rule lifetime, explicit phase and occurrence semantics. Preserve operation reconciliation, evidence completeness and capability/compatibility boundaries.
- Use ORKA acceptance cases as external proof without importing ORKA into KESTREL; preserve original coverage and real-Kafka fidelity limits. Adopt by exact candidate and release identity; publication remains owner decision.

Consequences: a coordinated pre-1.0 public API change may be appropriate; exact signatures/schema and compatibility strategy require design approval. Proposed amendments affect ADR-0008, 0012, 0014, 0016 and 0017. All existing accepted contracts continue to govern until explicit amendment. No proposal authorizes new backend SPI semantics, weakened evidence or product support claims. Implementation and proof tracked separately.
