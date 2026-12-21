# kfake backend (Go)

The production KESTREL simulator backend: a Go sidecar built on [kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake). It serves the control protocol ([ADR-0010](../../docs/adr/0010-control-protocol.md)) and hosts one kfake cluster per session. The design and what it advertises are in [ADR-0011](../../docs/adr/0011-kfake-backend.md).

It advertises only what a contract test proves, and refuses anything else with the exact missing capability ids, never ignoring it. The authoritative list is `Advertised()` in [`adapter/capability/capability.go`](adapter/capability/capability.go); the contracts that prove it are named in [ADR-0011](../../docs/adr/0011-kfake-backend.md). The transport view that records responses and closes and loses acknowledgments is a wrapper over the kfake listener in `adapter/cluster` ([ADR-0013](../../docs/adr/0013-kfake-transport-view.md)), and the sidecar builds on a patched copy of kfake ([ADR-0018](../../docs/adr/0018-kfake-extension-strategy.md), `third_party/kfake/PATCHES.md`).

The backend is intended to make extensive tests of real applications fast, while retaining native Kafka behavior and independent evidence. Its controlled Go tests can use `testing/synctest` and a virtual network; production sessions still use real time and TCP. Follow [deterministic tests](../../docs/development/test-determinism.md), [conformance](../../docs/adr/0009-conformance-contract.md) and the [acceleration design direction](../../docs/design/accelerated-scenario-execution.md). Do not change broker timer semantics or advertise new acceleration mechanisms without qualification and the ADR-0018 change process.

## Running it

```text
./gradlew :kestrel-backends:kfake:buildSidecar        # build/kestrel-kfake (needs Go; generates the wire code first)
kestrel-kfake --listen 127.0.0.1:0                     # prints "listening <address>"
```

It listens on loopback only and refuses any other address: the control plane has no authentication or TLS. `--retention` sets the events kept per session, `--debug-listen` enables a read-only endpoint the contract tests use (the last recorded sequence of a session; not part of the protocol).

## Generated code

`internal/wire` holds the Go bindings of `kestrel-protocol`. It is **generated and git-ignored**: `./gradlew :kestrel-backends:kfake:generateGoWire` builds it with the same pinned `protoc` the Java adapter uses and with `protoc-gen-go` and `protoc-gen-go-grpc` at the versions pinned as `tool` directives in `go.mod`. A fresh checkout must run it before `go build`; `./gradlew build` does.

## Checks

`./gradlew build` generates the wire code, builds the sidecar, runs `go vet` and `go test -race`, and runs the Java backend contract suite against the sidecar through the gRPC adapter (`kestrel-tests/kfake-backend`). The Go checks alone:

```text
./gradlew :kestrel-backends:kfake:generateGoWire
cd kestrel-backends/kfake && go build ./... && go vet ./... && go test -race ./...
```

`internal/boundaries` enforces the import rules: production code never imports the spike packages, only `adapter/cluster` and `adapter/requestmatch` import kfake or franz-go, and only `adapter/control` imports the generated wire types.

## Requirements

kfake requires **Go 1.26**. `go.mod` is the single source of truth, and CI reads the Go version from it. kfake is pre-1.0 and versioned by pseudo-version, so its API can change; keep it pinned.

## Layout

- `cmd/kestrel-kfake/`: the sidecar
- `adapter/capability/`: what is advertised, and what a rule needs
- `adapter/cluster/`: one kfake cluster (the only code, with `requestmatch`, that imports kfake)
- `adapter/requestmatch/`: request identity and occurrence counting (ADR-0005)
- `adapter/recorder/`, `adapter/observe/`: the event recorder and what is recorded through it (ADR-0006)
- `adapter/session/`: a session (cluster, recorder, rules) and the registry that owns session lifecycle
- `adapter/control/`: the gRPC service and all translation to the wire types
- `internal/wire/`: generated, not checked in
- `spike/`, `cmd/spike-broker/`: the feasibility spike ([report](../../docs/spikes/kfake-feasibility.md)), kept as a canary for kfake behavior and isolated from production code
