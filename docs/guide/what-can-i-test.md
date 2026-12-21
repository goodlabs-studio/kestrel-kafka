---
description: Explore Kafka resilience testing workflows for producer retries, consumer groups, transactions, connection failures and protocol faults.
---

# What can I test with KESTREL?

KESTREL lets you exercise Kafka clients and applications against a controlled cluster, inject failures at defined points and inspect the evidence of recovery. Choose an experiment based on the behavior you want to verify, then validate it against your execution target.

## Explore testing recipes

| I want to test… | Start here |
| --- | --- |
| Producer retries after a retriable error | [Producer recovery](recipes/producer-recovers.md) and [negative control](recipes/producer-does-not-recover.md) |
| Recovery after a lost Produce acknowledgment | [Lost acknowledgment](recipes/lost-acknowledgement.md) |
| Requests or responses held at a synchronization point | [Holds](recipes/holds.md) |
| Consumer group recovery | [Group rebalance](recipes/group-recovery.md) |
| Transaction and offset evidence | [Transaction witnesses](recipes/transaction-witness.md) |
| Whether an injected fault actually occurred | [Verify fault application](recipes/verify-fault-applied.md) |
| Explicit rejection of unsupported behavior | [Unsupported capabilities](recipes/unsupported-capabilities.md) |

These recipes illustrate how to express experiments; they are not a support matrix.

## Find reusable experiments

Browse the [generated scenario catalogue](../generated/inventory/catalogue.md) for definitions, parameters, workload plans and required capabilities. Use the [catalogue guide](using/catalogue.md) to bind an existing definition, [bind your implementation](using/consumer-workflows.md#test-your-own-implementation), or [author a portable scenario](using/consumer-workflows.md#author-an-experiment-with-stable-action-ids) for a new experiment.

## Check your execution target

- Inspect the [generated backend capability matrix](../generated/inventory/capabilities.md) and negotiate the capabilities of your configured session.
- For managed and consumer-bound execution, preflight the bound definition, executor or binding, and target before provisioning. See [managed actors](using/managed-actors.md).
- For Apache Kafka fidelity claims, consult the [recorded conformance results](../conformance/fidelity-catalogue.tsv) for the exact variant, broker and client versions. See [real Kafka testing](real-kafka-backend.md).

Discovery and admission do not establish a successful execution or real-Kafka conformance. For broad suites against your actual application, see [run many scenarios efficiently](using/efficient-hosts.md); retain real-Kafka tests where the simulation does not establish the needed fidelity. Only `Passed` is a passing experiment; see [outcomes](concepts/outcomes.md).

## Next

- [Quickstart: Java and JUnit](getting-started/java.md)
- [Quickstart: remote control](getting-started/remote.md)
- [Testing recipes](recipes/index.md)
- [Core concepts](concepts/index.md)
