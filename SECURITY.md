<!--
SPDX-FileCopyrightText: 2026 GoodLabs Studio
SPDX-License-Identifier: Apache-2.0
-->

# Security policy

KESTREL is an experimental, pre-1.0 testing framework. It runs Kafka test clusters and a loopback control API on a developer's or CI machine; it is not designed to be exposed to untrusted networks.

## Supported versions

Only the latest pre-release is considered for security fixes. There are no long-term-support branches.

## Reporting a vulnerability

Please report suspected vulnerabilities **privately**, not in a public issue or pull request. Use GitHub's private vulnerability reporting: open the repository's **Security** tab and choose **Report a vulnerability**.

Include the affected version (the pinned distribution version and archive checksum, or the source commit), your operating system and Java version, a minimal reproduction, and the impact you believe it has. Redact credentials and sensitive data.

We aim to acknowledge a report within a few working days. Please allow time for a fix before any public disclosure.

## Scope notes

* The remote host authenticates callers with a credential verifier on its standard input and listens on loopback only. Non-loopback hosting, TLS on the host listener and multi-principal hosting are not built.
* The packaged backend executable is extracted, checksum-verified before every launch, and cached in the system temporary directory.
