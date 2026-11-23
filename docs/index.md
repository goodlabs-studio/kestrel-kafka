# KESTREL documentation

KESTREL is a framework for running repeatable Kafka failure and recovery scenarios against replaceable cluster backends. The scenario catalog and execution semantics are the product; simulators are replaceable infrastructure.

This site assembles two kinds of content, and keeps them apart:

- **Authored documents**, written and reviewed in the repository under `docs/`: the architecture overview, the architecture decision records (ADRs), the policies and the design records. They are shown here exactly as they are in the repository.
- **Generated references**, produced from the source on every build and never edited by hand: Javadoc from the Java source, and Markdown and JSON from the versioned `.proto` schemas. See the [reference overview](reference/index.md).

## Four contract surfaces

| Surface | For | Generated from | Reference |
| --- | --- | --- | --- |
| Java consumer API | Code that builds and runs scenarios from the JVM | Java source (Javadoc) | [scope](reference/java-api.md), [Javadoc](generated/java/java-api/index.html) |
| Remote consumer API, `kestrel.remote.v1` | Clients of the remote host, in any language | `remote.proto` (protoc-gen-doc) | [scope and status](reference/remote-api.md), [schema](generated/proto/remote-v1/remote-v1.md) |
| Backend SPI and adapters | Implementers of a cluster backend | Java source (Javadoc) | [scope](reference/backend-spi.md), [Javadoc](generated/java/backend-spi/index.html) |
| Internal sidecar protocol, `kestrel.control.v1` | The Java core and a backend process; **not a consumer API** | `control.proto` (protoc-gen-doc) | [scope and status](reference/sidecar-protocol.md), [schema](generated/proto/control-v1/control-v1.md) |

The Java remote host, the Java process that serves the remote consumer API, has its own [reference](reference/remote-host.md) and is not part of the Java consumer API.

## What a reference does not say

A generated reference shows the schema or the source **as it is in this revision**. It does not say that a contract is accepted, nor how much of it is implemented. That is stated only by the [ADR index](adr/README.md): every ADR carries a decision status (Proposed, Accepted, Superseded, Rejected) and, separately, an implementation status (Planned, Partial, Implemented, Verified). Parts of `kestrel.remote.v1` are Proposed (see ADR-0017); a message that appears in the schema reference is not thereby a settled part of the API.
