# ORKA resilience crosswalk

Source: `orka-lite-scenario-tests` at `51b49d5c64b916a580f130fbb2d1c3e14bda5551`, the operational catalogue of 2026-10-17
and its coverage matrix of 2026-10-22: **255** cases (27 COVERED, 77 PARTIAL, 119 MISSING, 32 UNSUPPORTED **in ORKA's own
tests**) and 78 executable resilience scenarios. Those statuses describe ORKA's test coverage. They are not KESTREL
capability declarations and not Kafka fidelity results, and nothing here converts one into the other.

`orka-crosswalk.tsv` is the data, one row per catalogue case. [`OrkaCrosswalkTest`](../../kestrel-tests/architecture/src/test/java/studio/goodlabs/kafka/kestrel/architecture/OrkaCrosswalkTest.java)
checks it offline on every build (#248).

## Ownership

KESTREL owns generic Kafka scenario semantics, faults, evidence and fidelity. ORKA owns its proxy, Consul and routing
cache, product assertions (R01 to R10) and the compatibility verdict. No ORKA type, runner or assertion is copied.

| `ownership` | Meaning | Count |
|---|---|---|
| `generic` | A Kafka behaviour KESTREL should be able to produce and witness | 155 |
| `composable` | A Kafka-side fault an external orchestrator pairs with its own non-Kafka disruption | 20 |
| `orka-only` | Proxy, Consul, routing cache or product behaviour: out of scope | 65 |
| `inapplicable` | No Kafka semantics a backend can hold to (DNS, mixed-version upgrade, certificate rotation, ...) | 15 |

## Columns

- `kafka_requirement`: the ORKA stimulus, quoted from the catalogue.
- `mechanism`: how the effect is produced, so evidence strength is never mixed up. `client-side` is a fault inside a
  client; `wire-loss` loses or withholds a real broker response on the wire (before or after the broker applied the
  request); `synthetic-broker-response` is a protocol-aware answer the backend fabricates (not an error the broker
  provoked itself); `broker-state` is a behaviour the broker produces from its own state; `topology` is cluster
  membership, leadership or topic lifecycle; `transport` is a connection-level fault. ORKA's T04a (error 59 raised in
  the client, then assisted `InitProducerId`) and T05 (acknowledgment dropped inside the client, then same-batch retry)
  are `client-side` mechanisms; the corresponding KESTREL rows are `synthetic-broker-response` and `wire-loss`, and
  **neither is evidence of the other**.
- `kestrel_capabilities`: capability ids of the kfake backend that implement the row (checked against the backend's list).
- `kfake`: `supported` (advertised and proven by a contract, no gap), `partial` (building blocks exist, the named gap
  remains), `unsupported` (not offered; the gap is the exact reason), `not-applicable`.
- `real_kafka`: `no-fixture` for every KESTREL-owned row. There is no real-Kafka reference fixture yet (#26), so nothing
  is claimed against real Kafka.
- `fidelity`: `Unverified` for every KESTREL-owned row, `Inapplicable` otherwise. A comparison result must exist before
  this column may say anything else, and the test refuses it.
- `realism`: `realistic`, `adversarial` (a robustness probe a healthy cluster would not produce) or `not-comparable`.
- `gap`: the blocking capability; `-` only where `kfake` is `supported`.

## Summary

Of the 175 KESTREL-owned cases, kfake supports 14 with a proving contract, 59 in part, and 102 not at all. The
largest groups of gaps are broker restart and controller election (ADR-0011), faults on APIs other than Produce and
OffsetCommit, the transaction APIs, and replication (ISR), which kfake does not model.
