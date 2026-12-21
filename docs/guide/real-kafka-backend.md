# Running against real Apache Kafka

The backend `kafka` drives a real Apache Kafka cluster through KESTREL's ordinary ports, so the same scenario and the same
assertions run against it and against kfake. It is selected by name and options, by the Java API or by the remote API
(`CreateSession.backend` and `backend_options`). Its design is [ADR-0021](../adr/0021-real-kafka-backend.md).

Use real Kafka as the reference for KESTREL's simulator fidelity and for consumer integration claims outside qualified simulation behavior. The objective is to pay the cost of generic fidelity comparisons in KESTREL, then reuse the qualified simulation for broad, fast tests of actual downstream implementations. Consult the [fidelity catalogue](../conformance/fidelity-catalogue.tsv) for precisely what was compared; a passing simulator run alone is not a conformance result.

## What it offers

A workload connects to an **interposer** in front of the broker. The interposer records each request and response, and
acts at two points only:

| Point | Phase | What a rule can do there |
| --- | --- | --- |
| a request read, not yet forwarded | `BEFORE_APPLY` | observe it, disconnect or reset the connection, answer a synthetic error |
| the broker's genuine response read, not yet written | `BEFORE_SEND` | withhold it (until released, or for a bound) |

All of it for Produce. Observation events carry the typed Produce details the interposer reads from the wire (producer
identity, acknowledgment mode, connection). Partition offsets can be read through the ports. A bounded log witness is implemented as a candidate capability, with native qualification required.

A scenario that needs more is refused `UNSUPPORTED` at preflight, naming the capability, before anything starts. Not
offered: the phase between apply and response (the interposer has no such point), a broker-originated error, response
errors (so a remote `recovery` assertion), multi-broker clusters, broker restart and leader movement.

A synthetic error is made by the interposer, never by the broker: its capability id says so, and a scenario must not
treat it as a broker-originated error.

## What Kafka it presents

Before anything starts, the backend promises the release it was told (the image tag for `managed`, `kafka-release` for
`external`) and nothing else; a release it was not told, or more than one broker, is refused. A scenario that needs an API
version or a feature is therefore refused until the broker runs. The running session reports what the broker itself
states for each API, cut to what the interposer can read, and a version outside that is never claimed.

## Getting it

Two artifacts of the distribution: `kestrel-backend-kafka` (the backend: the core and the Kafka client, no Docker and no
container library) and `kestrel-backend-kafka-managed` (the managed provisioner: that backend and a container library; the
host that runs it needs a Docker daemon). A host offers the backend when the first is on its classpath and the `managed`
provisioner when the second is.

## Selecting it

| Option | Meaning |
| --- | --- |
| `provisioner` | `external` (default), or `managed` when the managed artifact is on the classpath |
| `bootstrap`, `witness-bootstrap` | the cluster to use and a second listener of it that is never interposed (`external`) |
| `broker-id`, `kafka-release` | what the cluster is, for the record (`external`; an unknown release stays `unknown`) |
| `kafka-image` | the image (`managed`; default `apache/kafka:3.9.2`) |
| `interposer-listen-host`, `interposer-port`, `interposer-advertised-host` | where the workload connects; the advertised host must be reachable from where the workload runs |
| `startup-timeout`, `event-retention` | seconds for provisioning, and events kept for replay |

An option nobody reads, or a combination that cannot work, is refused when the backend is created.

## An external cluster

Configure its client listener to advertise the interposer's address (the host in `interposer-advertised-host` and the fixed
`interposer-port`), and provide a separate witness listener whose advertised addresses do not lead to the interposer.
Before anything starts the backend checks what Kafka's own metadata lets it check: it refuses a bootstrap that is the
interposer's own endpoint (the same host and port, another name for the address, or a wildcard listen address on that
port), a witness bootstrap that the interposer would accept, and a witness listener that advertises the interposer's
endpoint for any broker or cannot be asked. It cannot check that your client listener advertises the interposer's
address, or the network between the harness and the cluster. Without a witness listener an independent comparison
cannot be made.

## The witness is never interposed

The independent read of what Kafka stored must not be visible to a rule, delayed or counted. The managed broker has a
`WITNESS` listener of its own for that, and a client bootstrapped on it learns only witness addresses, however the cluster's
metadata changes. In Java, `RealKafkaSessions.witnessBootstrap(session)` gives the address; a remote consumer reads it from the opened
session (`Opened.witness_bootstrap_servers`). A scenario run does not return it yet.

## What is verified

Two fault scenarios are compared with kfake and retained as **Reproduced**: `produce.lost-ack-retry`, variant
`withhold-before-send`, and `produce.before-apply-disconnect`, on Apache Kafka 3.9.2 with `kafka-clients` 3.9.2 and the
recorded configuration. The other declared variant of the first, `disconnect-after-apply`, is not comparable (the
interposer has no such phase) and stays Unverified. That says nothing about other Kafka releases, clients or faults; see the [fidelity catalogue](../conformance/fidelity-catalogue.tsv) and
ADR-0009. To run the real-Kafka tests: `./gradlew :kestrel-tests:kfake-backend:realKafkaConformance` (needs Docker, fails
without it, never part of `build`).


## Bounded record witness

`LogRead` uses the witness listener directly with a Kafka consumer, not the interposer or the SUT. In the candidate implementation it returns actual visible record offsets, key/value bytes, start/end bounds and completeness for `READ_COMMITTED` or `READ_UNCOMMITTED`. It uses the ordinary Kafka visibility rules (including control-record and aborted-transaction filtering), `UNORDERED` consistency and no event frontier. Read quiescent isolated partitions; no atomicity across reads or safety under concurrent destructive mutation is promised. Oversized, unstable and unreadable ranges do not become complete evidence; a smaller caller record limit returns an incomplete prefix. The limit is 16,384 offsets, 1 MiB of retained record data/accounting and a 30-second read deadline. See the [ADR](../adr/0021-real-kafka-backend.md) for scope and qualification.
