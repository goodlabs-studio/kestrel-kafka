# Remote host (Java)

The Java process that serves the remote consumer API (`KestrelHost`, with its options). It is an adapter over the same core as the other consumers, and it is distributed in the verified release archive or development pin, not separately through Maven Central (ADR-0017). It is neither the Java consumer API nor the remote API itself; the remote API is the [schema](remote-api.md). The pin built from this source contains a runnable host ZIP with a POSIX launcher, as well as the classpath assembly. See [host installation and launch](../development/pinned-consumption.md#the-host-distribution-and-its-launcher) and [managed executor installation](../guide/using/managed-actors.md#the-optional-kafka-java-client-adapter).

- [Javadoc](../generated/java/remote-host/index.html), generated from the packages that [`package-classification.txt`](../../kestrel-dist/package-classification.txt) designates public and that [`kestrel-docs/build.gradle.kts`](../../kestrel-docs/build.gradle.kts) assigns to this surface.
- Status: the [ADR index](../adr/README.md), ADR-0016 and ADR-0017.
