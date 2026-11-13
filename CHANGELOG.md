# Changelog

All notable changes to KESTREL are recorded here, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/) with the pre-release stages of
[ADR-0008](docs/adr/0008-consumer-api-distribution-release.md). Pre-1.0, a minor release may break the
public API; every break is listed.

A release adds a `## [<version>]` section here. The release workflow refuses a release version that has
none, and publishes this section as the release notes.

## [Unreleased]

Nothing has been released. The artifacts of ADR-0008 can be built and verified locally
(`./gradlew :kestrel-dist:verifyDistribution`), and none has been published.
