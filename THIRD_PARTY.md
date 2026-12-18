# Third-party material

KESTREL is licensed under the Apache License 2.0 (`LICENSE`); the project notice is `NOTICE`. This file says which third-party
material the repository and its distributions contain and where its notices are. It is deliberately not a dependency inventory:
a list kept by hand goes stale, so the notices of a distribution are derived from the dependency graph it was built from.

## In the repository

- **kfake (vendored, modified).** `kestrel-backends/kfake/third_party/kfake` is a copy of `github.com/twmb/franz-go/pkg/kfake`
  (franz-go), Copyright 2020, Travis Bischel, BSD-3-Clause, with KESTREL's patches. Its `LICENSE` is the upstream text and
  `PATCHES.md` records the modifications; neither is edited here, and the files carry no KESTREL header.
- **Gradle wrapper.** `gradlew`, `gradlew.bat` and `gradle/wrapper/gradle-wrapper.jar` are the unmodified Gradle wrapper
  (Gradle Inc., Apache-2.0). They are used to build; no distribution contains them.

## In the distributions

- **Source and binary jars** (`kestrel-core`, `kestrel-backend-kfake`, `kestrel-junit5`, `kestrel-backend-kafka`,
  `kestrel-backend-kafka-managed`, `kestrel-kafka-actors`, and the sidecar's main, sources and Javadoc jars) hold KESTREL's own code and carry `LICENSE` and
  `NOTICE` in `META-INF`. They bundle no third-party Java library: their dependencies are declared in the POM and resolved by the
  consumer, with their own licences.
- **Sidecar source jar.** It includes the vendored kfake source with its `LICENSE` and `PATCHES.md` (and its `go.mod` and `go.sum`).
- **Platform sidecar jars** (`kestrel-backend-kfake-sidecar-<platform>.jar`) embed a compiled Go executable. Each carries, under
  `META-INF/kestrel/third-party/go/`, the licence and notice files of the Go packages that executable is compiled from for that
  platform (`modules/`), the packages with their identified licences (`GO-DEPENDENCIES.txt`), and the Go distribution's own `LICENSE`
  and `PATENTS` (`go-standard-library/`). They are derived from the compiled package graph with `go-licenses`; the build fails
  when a licence cannot be identified or is not on the reviewed list of permissive licences.
- **Pinned archive and host jar.** A pin (never a release) also carries the self-contained host jar, which bundles gRPC, protobuf,
  Netty and their dependencies. For every bundled dependency the licence and notice files of its jar are kept under
  `META-INF/licenses/<group>-<artifact>-<version>/`, so entries with the same name in different jars do not overwrite each other. A dependency
  whose jar holds no licence text fails the build unless a reviewed licence text for it is kept in `kestrel-host/legal/`. The archive
  holds `LICENSE`, `NOTICE` and this file at its root.
- **Go bindings module in the pin.** The pin carries the generated Go stubs of `kestrel.remote.v1` (`kestrel-remote-go-bindings`), generated from
  KESTREL's own schema and carrying KESTREL's header. The Go binding session module (`kestrel-remote-go-binding-session`) is KESTREL's own source
  with KESTREL's header. The module declares gRPC and protobuf in its `go.mod`; it bundles none of them.
  `kestrel-kafka-actors` declares `kafka-clients` the same way: the jar holds KESTREL's code only (`verifyArtifactContents` fails it if it
  contains the client), so no notice of the client is owed by the archive and the consumer's resolution brings its own.

`:kestrel-dist:verifyDistribution` checks each of these.

## Used to build, not distributed

Gradle plugins and tools (including the protobuf compiler and the gRPC code generator, `go-licenses`), test libraries and
fixtures, the documentation toolchain, and the Go consumer test harness (`kestrel-tests/remote-go`) are not part of any
distribution, so their licences are not reproduced in one. Generated code (the `.pb.go` and Java protobuf classes) is generated
from KESTREL's own schemas and carries KESTREL's header.

## Not verified

The build identifies and preserves the licence texts that dependencies ship; it does not judge compatibility beyond the reviewed list
of permissive licences for Go, and it does not read the licence a Maven POM declares. A legal review of a release is still a human task.
