# Backend SPI and adapters

The contracts between the Java orchestration and a pluggable cluster backend (the session-scoped outbound ports), and the public adapters that implement or serve them: the compatibility registry and the gRPC adapter to the sidecar. This is **not** the consumer API.

- [Javadoc](../generated/java/backend-spi/index.html), generated from the packages that [`package-classification.txt`](../../kestrel-dist/package-classification.txt) designates public and that [`kestrel-docs/build.gradle.kts`](../../kestrel-docs/build.gradle.kts) assigns to this surface. Types of the [Java consumer API](java-api.md) that it mentions are linked to that Javadoc.
- The wire contract the gRPC adapter speaks is the [internal sidecar protocol](sidecar-protocol.md).
- Status of the decisions behind it: the [ADR index](../adr/README.md), in particular ADR-0003, ADR-0004 and ADR-0010.
