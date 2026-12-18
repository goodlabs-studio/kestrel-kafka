# kestrel-protocol

The language-neutral control-plane schema (Protocol Buffers / gRPC) that lets the Java core talk to a backend running in another process, such as the Go kfake sidecar. Version 1 is `src/main/proto/kestrel/control/v1/control.proto`; the rationale and what each message is derived from are in [ADR-0010](../docs/adr/0010-control-protocol.md).

This module holds the schema only. It has no build of its own: for the consumer API (`kestrel/remote`) `kestrel-definition` compiles the messages for Java (shared by the host and the Java engine, #525) and `kestrel-host` adds the gRPC service stubs; `kestrel-adapters/grpc` compiles the control schema for Java (Gradle fetches pinned `protoc` and `protoc-gen-grpc-java`) and `kestrel-backends/kfake` compiles it for Go (`generateGoWire`: the same `protoc`, with the Go plugins pinned in `go.mod`). Nothing is installed locally and no generated source is checked in.

## Rules (enforced)

- The schema is an **infrastructure contract**, not the domain model. Ids are opaque strings and Kafka API keys and error codes are plain numbers, so the vocabulary can grow without a schema change and unknown values stay representable.
- Generated types never cross into `kestrel-domain` or `kestrel-application`. Only `kestrel-adapters/grpc` and the Go backend (`adapter/control`) may depend on them; ArchUnit rules fail the build otherwise, and so does a transport library on the core's runtime classpath.
- Domain to wire mapping lives in exactly one place, `WireMapper` in the gRPC adapter.
- A backend written in Java can implement the application's ports directly and never touch this schema.
- The control plane carries setup, rules, mutations, observations and results. It never carries Kafka request traffic: the system under test talks to simulated brokers over ordinary TCP.

## Changing the schema

Version 1 is the only version. A change that older peers cannot read needs a new protocol version and an update to the negotiation range; a compatible addition (a new field) does not. Either way, update ADR-0010 in the same change.
