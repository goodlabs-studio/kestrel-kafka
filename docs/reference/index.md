# Reference overview

The [Java API map](java-api.md) and [remote service map](remote-api.md) guide you to the appropriate types and methods. Detailed references are generated from source on each build; no generated output is committed.

| Reference | Generator | Source of truth | Output |
| --- | --- | --- | --- |
| Java consumer API, backend SPI and adapters, remote host | Javadoc (the pinned JDK, `-Xdoclint:all,-missing`, warnings are errors) | the public packages that [`kestrel-dist/package-classification.txt`](../../kestrel-dist/package-classification.txt) designates, each assigned to one surface in [`kestrel-docs/build.gradle.kts`](../../kestrel-docs/build.gradle.kts) | one Javadoc tree per surface, never merged |
| Remote consumer API | `buf generate` with `protoc-gen-doc` | [`remote.proto`](../../kestrel-protocol/src/main/proto/kestrel/remote/v1/remote.proto) | Markdown, JSON, and the `.proto` itself |
| Internal sidecar protocol | `buf generate` with `protoc-gen-doc` | [`control.proto`](../../kestrel-protocol/src/main/proto/kestrel/control/v1/control.proto) | Markdown, JSON, and the `.proto` itself |

Descriptions come from the comments in the source and are shown as written. Where the source has no comment, the reference has none: [the list of public Java elements without a Javadoc comment](../generated/javadoc-gaps.txt) is generated with each build, and the protobuf reference leaves an element without a comment empty.

## Machine-readable forms

The site does not need JavaScript to read a reference. For tools and agents:

- the protobuf references are also JSON ([remote](../generated/proto/remote-v1/remote-v1.json), [sidecar](../generated/proto/control-v1/control-v1.json)), and each `.proto` is served beside its reference;
- Javadoc is plain HTML, with an `element-list` listing the packages of each tree;
- the source of truth, the `.java` and `.proto` files and their comments, is in the repository.

## Versions and status

The Java and protobuf references describe this revision of the repository. Whether a contract is Accepted or Proposed, and how far it is implemented, is stated by the [ADR index](../adr/README.md) alone.

Building and previewing the site locally: [`kestrel-docs/README.md`](../../kestrel-docs/README.md).

## Runtime vocabulary inventories

- [Backend capability matrix](../generated/inventory/capabilities.md): static advertisements from both backends.
- [Scenario catalogue reference](../generated/inventory/catalogue.md): concrete default revisions, parameters, ordered actor-action inventories or legacy phases, assertions and derived requirements.
