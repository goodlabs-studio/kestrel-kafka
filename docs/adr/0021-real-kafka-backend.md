# ADR-0021: The real Apache Kafka backend and its interposer

**Status:** Proposed (#299). The owner directed this initiative (a real-Kafka backend and independently verified fault conformance), which is the separate approval ADR-0018 asks for before a second backend exists; that is recorded here and the ADR is accepted when its pull request is.

**Implementation:** Partial (#299). A real-Kafka backend (`kafka`) exists behind the backend SPI, with an interposer in front of one broker and a managed provisioner for one pinned `apache/kafka:3.9.0` KRaft broker. It advertises a small set of capabilities, each proven by a registered contract against real Kafka 3.9.0. Two fault scenarios are compared with kfake and retained as **Reproduced**: `produce.lost-ack-retry`, variant `withhold-before-send`, and `produce.before-apply-disconnect`. The backend resolves compatibility (ADR-0007): it promises the release the provisioner states and nothing else, and the running session reports what the broker itself states. The backend and the managed provisioner are two artifacts of the distribution (`kestrel-backend-kafka`, `kestrel-backend-kafka-managed`), staged and checked by `verifyDistribution`; no release has been made with them. Not built: multi-broker, broker restart and leader movement, any phase other than `BEFORE_APPLY` and `BEFORE_SEND`, response errors, state other than partition offsets, Kafka 4.x, and a second client.

## Context

kfake is the only backend that processes Kafka requests (ADR-0011). Real Kafka was only the conformance reference (ADR-0009): a fixture nothing controlled, so every fault comparison was `Inconclusive` and every fault scenario `Unverified`. ADR-0003 and ADR-0006 name a second request-processing backend as the outstanding proof that the ports and the observation contract do not depend on kfake's request pipeline, and ADR-0018 says that the fidelity cases kfake cannot model go to a real-Kafka backend.

## Decision

### One backend, provisioned in two ways

The provider `kafka` (`RealKafkaBackendProvider`) is selected by name and options like any backend, by the Java API or by `CreateSession.backend` and `backend_options` of the remote API. A cluster is brought up by a `KafkaClusterProvisioner`, the backend's own port:

- `external` (built in): an operator-managed cluster, given by `bootstrap` and `witness-bootstrap`. The operator must configure its client listener to advertise the interposer's address and must provide a witness listener; the backend cannot check either from outside and says so.
- `managed` (separate artifact `kestrel-backend-kafka-managed`, Testcontainers, needs Docker): a pinned broker with named listeners. Nothing in the backend or its public types depends on a container library, and `verifyDistribution` fails if the artifact `kestrel-backend-kafka` contains or depends on one. A host that should offer `managed` carries the second artifact; without it, naming `managed` is refused with the provisioners that are available.

Options are a closed list; an unknown option, one out of its range (a retention of zero, a port above 65535, a timeout of zero), or one that cannot work with the others, is refused when the backend is created, before any cluster, container or port exists.

### An interposer, with two interception points

The interposer relays between the system under test and one broker. It decodes frames with the Kafka client's own protocol classes, so the layout of every version is Kafka's. A request of an API or version those classes do not know is relayed untouched and counted as unattributed; nothing about it is guessed. It has exactly two points at which it can act:

| Point | What has happened | ADR-0015 phase |
| --- | --- | --- |
| P1: a request read in full, not yet forwarded | nothing has reached the broker | `BEFORE_APPLY` |
| P2: the broker's genuine response read in full, not yet written to the client | the broker processed the request and a genuine response exists and can be held | `BEFORE_SEND` |

It has no point between the broker finishing a request and writing its response, so it offers no `AFTER_APPLY_BEFORE_RESPONSE` cell. A cell is never advertised for the nearest mechanism: a scenario that needs the phase the interposer does not have is `Unsupported`, naming the capability, before anything starts. What the broker did with a request is established only by the independent witness's read of the log, never by the interposer.

A response held at P2 blocks the later responses of its connection, as on a real broker, and is discarded, never written, when the connection ends or the session closes. Which requests a rule selects is decided on the whole decoded request, never on what an observation lists (an event lists at most 64 partitions, the request may address more); and a rule that acts on a response is neither matched nor counted for a request that has none (a Produce with `acks=0`), so it never spends the occurrence it was written for. A response the interposer makes itself (an error answered at P1) is synthetic: the capability id says so (ADR-0015 section 5), the broker never sees the request, and it must not be taken for a broker-originated error. A genuine broker error remains unsupported.

### The witness is never interposed

The managed broker has four named listeners. `CLIENT` advertises the interposer's address, so a workload that bootstrapped through the interposer stays on it after metadata discovery. `WITNESS` advertises its own published port, never an interposer port. A broker returns, in every metadata answer, the advertised address of the listener a request arrived on, so a client bootstrapped on `WITNESS` is routed to witness addresses for every broker it learns of, however the cluster's metadata changes. The independent log scan of a conformance run, and the backend's own administrative connections, use `WITNESS` only, so none of their requests can be matched by a rule, delayed, counted or attributed to the workload. `RealKafkaSessions.witnessBootstrap` hands the address to a Java caller, and `Opened.witness_bootstrap_servers` (feature `session.witness-endpoints.v1`, ADR-0017) to a remote one, that must read Kafka independently; an external cluster is checked before anything starts: a witness bootstrap that is the interposer's endpoint (the same host and port, or a name that resolves to the same address and the same port) is refused, and so is one whose listener, asked for its brokers, advertises the interposer's endpoint, which would send a client through the faults after its first answer; a listener that cannot be asked is refused too. The check reads Kafka's own metadata and says nothing about the network between a harness and the cluster. An external cluster without a witness listener cannot be compared, and its comparison is `Inconclusive`, never answered from the backend's self-report.

### What is advertised

`fault.arming`; observation events and the typed fields the interposer reads from the wire (producer identity, acknowledgment mode, connection identity, frame sizes); `fault.observe`, disconnect and reset at `BEFORE_APPLY`, withhold (signal and bound) at `BEFORE_SEND`, and one synthetic error, all for Produce; partition offsets read through the witness listener. Each is proven by a registered contract against real Kafka 3.9.0 (`RealKafkaBackendContractTest`, with `HonestyCheck`, and `RealKafkaBackendHonestyTest` without Docker). The partition-offsets witness is the backend's own read and its provenance says so; it is not an independent witness.

### Compatibility (ADR-0007)

`resolveCompatibility` promises, before anything starts, the release the provisioner states (the image tag for `managed`, the option `kafka-release` for `external`) and one broker; it states no API version and no feature, because neither is known until the broker runs. A release that is not known, or more than one broker, is not presented (`Unsupported`), never guessed. A requirement on what the promise does not state is therefore indeterminate, and the scenario is refused rather than run on a guess. The running session reports an effective profile: its release as the provisioner states it (an image tag is not independently verified) and the API versions the broker itself reports to a connection on the witness listener, cut to the intersection with what the interposer's parser can attribute. An API the broker supports and the parser does not know is left out. The effective profile keeps the promise (`deviationsFrom` is empty) and decides what the promise could not: on Apache Kafka 3.9.0 it states Produce 0 to 11.

### Fidelity of a fault comparison

A session releases what it owns step by step: every step is attempted, the broker container last and never skipped because an earlier step threw, the first failure is the one reported with the others attached, and a close that failed can be retried to release exactly what is left. The same holds for a start that fails: the failure that stopped it stays the reported one. Closing the interposer waits for the threads that relay and hold responses, so the end of a hold that the close discards is in the trace before the session closes its event log. An external bootstrap that is the interposer's own listening endpoint (the same host and port, another name for the address, or a wildcard listen address on that port) is refused before anything relays, since the interposer would forward every connection to itself.

A comparison runs one workload, written once, against both backends; the fault is armed and observed through the ports; Kafka's state is read by a client on a listener no rule can see. A run records what happened, not what was meant to: the fault is `ESTABLISHED` only when the events, correlated by request and cause, show that the first Produce was named by a fault at `BEFORE_SEND`, that its response was withheld by the hold that fault caused, that the hold reached the terminal state `DISCARDED` and that no response was ever written for that request, and that the producer retried with the same identity and was answered. A hold still unresolved, a response released and delivered, a hold of another request and a chain whose causes do not link are each not suppression. A claim is qualified by scenario, variant, exact Kafka release, client library version, configuration and mechanism (ADR-0009). The two sides' mechanism (`wire-loss` for the withheld response, `transport` for the cut connection) is an interposer in front of real Kafka and an in-process transport in kfake; what is shown is the effect a client sees, not an identical mechanism. The scenario `produce.lost-ack-retry` has a second declared variant, `disconnect-after-apply`: kfake covers it, and it is not comparable with real Kafka because the interposer has no after-apply phase, so its catalogue row stays `Unverified`.

## Consequences

- The ports and the observation contract are now satisfied by a backend with a different request pipeline, for the capabilities above. That is not yet a proof of portability for scenarios in general (ADR-0003 stays Partial).
- A scenario that needs more than the backend advertises is refused at preflight; the remote host reports `UNSUPPORTED` with the capability ids.
- The backend and kfake differ in what they can model: kfake cannot restart a broker, and the interposer cannot offer a phase between apply and response. Each says so instead of approximating.

## What is not built

Multi-broker clusters, broker stop and restore, leader movement, ISR and replication faults, coordinator-targeted faults, Fetch and offset faults, genuine broker-originated error injection, response errors (`observation.field.response-written.errors`, so a remote `recovery` assertion is unsupported), the log witness, Kafka 4.x, a second client, the witness address on a scenario run (a session returns it; a `Run` does not yet), and a release gate of its own for the two artifacts.
