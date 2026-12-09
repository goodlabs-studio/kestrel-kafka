---
description: Find KESTREL Java and gRPC API references, Kafka backend capabilities and reusable scenario definitions.
---

# Reference overview

Use the task-oriented API maps to find the right entry points, then consult the generated reference for signatures and fields. Both consumer APIs share the same execution semantics.

| Interface | Task-oriented guide | Exact reference |
|---|---|---|
| Java | [Java consumer API](java-api.md) | [Javadoc](../generated/java/java-api/index.html) |
| Remote control (gRPC) | [Remote consumer API](remote-api.md) | [Schema](../generated/proto/remote-v1/remote-v1.md) |

The [programming model](../guide/concepts/index.md) explains how to select an execution mode and use these interfaces.

## Runtime vocabulary inventories

- [Backend capability matrix](../generated/inventory/capabilities.md): advertised support, not proof of fidelity.
- [Scenario catalogue](../generated/inventory/catalogue.md): concrete revisions, parameters, workload plans, assertions and requirements.

## Machine-readable forms

- Remote consumer schema: [protobuf](../generated/proto/remote-v1/remote.proto), [JSON reference](../generated/proto/remote-v1/remote-v1.json).
- Java: the Javadoc tree is static HTML generated from public packages.
- Backend development: [backend SPI](backend-spi.md), [remote host](remote-host.md) and [internal sidecar protocol](sidecar-protocol.md) are separate from the consumer APIs.

## Versions and status

The generated references describe the source revision of this site. Match them to your distribution. The [ADR index](../adr/README.md) records contract and implementation status; a generated signature is not a guarantee of behavioral qualification.

For contributors, the [documentation build](../../kestrel-docs/README.md) describes generation and validation, and the [Javadoc gaps report](../generated/javadoc-gaps.txt) lists undocumented public elements.
