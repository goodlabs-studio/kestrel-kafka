# kestrel-scenarios

The scenario catalog: reusable Kafka failure and recovery scenarios written against the domain model. May depend on `kestrel-domain` and the application's inbound ports only (enforced by ArchUnit). A scenario never names a simulator.

No scenarios exist yet. The first three are chosen to stress the backend abstraction rather than to cover Kafka:

| Scenario | What it tests |
| --- | --- |
| Error on the Nth Produce | Request matching, occurrence counting, rule arming, interception |
| Leader change while producing | Cluster mutation, ordering, metadata recovery |
| Acknowledgment lost after append | State change versus response delivery; reported `Unsupported` where a backend cannot do it |

Each scenario declares the capabilities it requires. Planned directories: `producer/`, `consumer/`, `groups/`, `transactions/`.
