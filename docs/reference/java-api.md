# Java consumer API

The public Java API for building and running scenarios from the JVM, as ADR-0008 describes consumption: the domain model (steps, assertions, outcomes, capabilities, compatibility), the inbound ports, the composition entry point and the JUnit 5 adapter.

- [Javadoc](../generated/java/java-api/index.html), generated from the packages that [`package-classification.txt`](../../kestrel-dist/package-classification.txt) designates public and that [`kestrel-docs/build.gradle.kts`](../../kestrel-docs/build.gradle.kts) assigns to this surface.
- Status of the decisions behind it: the [ADR index](../adr/README.md), in particular ADR-0008 and ADR-0014. The design policy for the consumer APIs is [API_DESIGN](../policy/API_DESIGN.md).

Types that a backend implements are documented separately, in the [backend SPI](backend-spi.md). The consumer Javadoc does not document them.
