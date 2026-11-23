# Remote host (Java)

The Java process that serves the remote consumer API (`KestrelHost`, with its options). It is an adapter over the same core as the other consumers, and it is **not a published artifact** (ADR-0017): it travels only in a pin. It is neither the Java consumer API nor the remote API itself; the remote API is the [schema](remote-api.md).

- [Javadoc](../generated/java/remote-host/index.html), generated from the packages that [`package-classification.txt`](../../kestrel-dist/package-classification.txt) designates public and that [`kestrel-docs/build.gradle.kts`](../../kestrel-docs/build.gradle.kts) assigns to this surface.
- Status: the [ADR index](../adr/README.md), ADR-0016 and ADR-0017.
