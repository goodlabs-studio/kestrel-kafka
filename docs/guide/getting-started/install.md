---
description: Install KESTREL by pinning a verified distribution, configure your build, and confirm the installation works before writing a test.
---

# Install KESTREL

KESTREL is not published to Maven Central. You obtain a **pinned distribution**: one archive, a version, and the SHA-256 you record for it. This page takes you from nothing to a verified installation. The next step is to [run a resilience test](java.md) or [control KESTREL from another language](remote.md).

## What you need

| You are... | You need | You do not need |
|---|---|---|
| **A consumer** running KESTREL from a pinned distribution | Java 17 or later; `bash`, `tar` and `sha256sum` or `shasum` (on Windows, Git Bash); the archive, its version and its SHA-256 | KESTREL source, Go, Docker, a Kafka installation, or Maven Central access for KESTREL itself |
| A consumer using the **remote API** | the above, plus matching gRPC bindings for your language (Go bindings and reusable binding-session support are included in the current pin) | a comprehensive KESTREL language SDK |
| A consumer of the **real-Kafka backend** | the above; Docker only for the managed provisioner | Docker for the external provisioner |
| **Building KESTREL, or this documentation, from source** | a JDK, Go and Python 3.9 or later (see [AGENTS.md](../../../AGENTS.md) and the [documentation build](../../../kestrel-docs/README.md)) | |

Consuming a released archive never requires the source-build environment. Third-party dependencies, such as `kafka-clients` and JUnit, resolve from your normal repositories.

Distributions package a sidecar for several platforms (`linux-amd64`, `linux-arm64`, `darwin-amd64`, `darwin-arm64`, `windows-amd64`). A packaged platform is not necessarily a verified one: only `linux-amd64` is exercised by KESTREL's CI. See [pinned consumption](../../development/pinned-consumption.md) for what is and is not established.

## 1. Choose and pin a distribution

Open the [GitHub Releases](https://github.com/goodlabs-studio/kestrel-kafka/releases) page, select a release, and download `kestrel-pinned-<version>.tar.gz` and `SHA256SUMS`. (A development pin built by a maintainer comes with a `<archive>.sha256` file instead.) Record the version and the archive's SHA-256 in your repository, in one reviewed change. The archives are not signed; the SHA-256 you record is the pin.

Use the documentation of the **same version**. The source tree, and the latest documentation, may be ahead of the release you pinned. A development pin built by a maintainer from a commit is consumed the same way but is not a release.

## 2. Verify the archive

The pin script is not inside the archive: download it from the repository at the tag of your release (or the development pin's source commit) and vendor it into your project (for example `curl -fsSLO https://raw.githubusercontent.com/goodlabs-studio/kestrel-kafka/v<version>/kestrel-consumer-acceptance/pin/kestrel-pin.sh`). Then run:

```sh
bash kestrel-pin.sh consume --archive kestrel-pinned-<version>.tar.gz --version <version> --sha256 <64 hex digits> --into build/kestrel
```

The script checks the archive's checksum before reading anything from it, then every file inside, then your Java version and platform. It stops at the first failure and leaves nothing behind. On success the last line is `repo=build/kestrel/repo`, a Maven repository that holds only KESTREL. The full list of checks and exit codes is in [pinned consumption](../../development/pinned-consumption.md#consuming-and-verifying-the-archive).

## 3. Configure your build

Java and JUnit consumers resolve the group `studio.goodlabs.kafka.kestrel` from that directory only, and declare:

| Artifact | Purpose |
|---|---|
| `kestrel-core` | the public API |
| `kestrel-backend-kfake` | the packaged kfake backend |
| `kestrel-backend-kfake-sidecar` with your platform classifier | the backend executable, which KESTREL extracts, verifies and starts |
| `kestrel-junit5` | the JUnit adapter (optional) |
| `kestrel-kafka-actors` | the managed Kafka executor (optional; install its provider explicitly) |

The complete Gradle build is shown and explained in [step 2 of the Java quickstart](java.md#2-the-build). It passes the repository location and the version as `-Pkestrel.staging` and `-Pkestrel.version`.

A non-JVM consumer starts the host from the verified pin, using the [runnable host ZIP and POSIX launcher](../../development/pinned-consumption.md#the-host-distribution-and-its-launcher) or its classpath assembly. Go consumers can resolve the generated `remotev1` and reusable `bindingsession` modules from the same pin; see [remote setup](remote.md#generated-grpc-bindings). The command, the one-line handshake and the shutdown contract are in [starting the remote host](../../development/pinned-consumption.md#starting-the-remote-host).

### Where KESTREL keeps files

The JUnit extension and the remote host extract the packaged backend executable (about 21 MB for each build) into a cache directory, `kestrel-sidecar-cache-<user>` in the system temporary directory, verify its checksum before every launch, and keep it between runs. Nothing prunes it, so delete old entries when you no longer need them. To put the cache somewhere else in Java, set the `cache-dir` option of the `kfake` `ExecutionTarget`; to use an executable you manage yourself, point `KESTREL_SIDECAR_EXECUTABLE` at it. Everything else a run creates is removed when it ends.

## 4. Keep versions matched

| What | Must match |
|---|---|
| All `studio.goodlabs.kafka.kestrel:*` artifacts | one version, the pin's |
| The remote host jar | the same pin as the artifacts it is started with |
| Generated gRPC bindings and Go binding-session module | the same pin and schema as the host |
| These docs | the release you pinned |

The remote API is experimental and pre-1.0, so a binding generated from a different version may be refused or behave differently. Negotiate features with `GetCapabilities` before creating a run.

## 5. Verify the installation

Send one record to an isolated cluster. This is a smoke test of the installation only: no fault runs, and it says nothing about your system's resilience. [Step 6 of the Java quickstart](java.md#6-open-a-cluster-yourself-imperative-control) is the test; it passes when the record is produced and read back.

If something fails, see [Troubleshooting](../troubleshooting.md#kestrel-does-not-resolve-or-start).

## Next

* [Run a resilience test](java.md): an isolated cluster, a controlled fault, and verified recovery.
* [Reuse a catalogue experiment](../using/catalogue.md): discover, configure and run an existing specification.
* [Remote control from any language](remote.md).
