# kfake backend (Go)

The initial simulator backend: a Go sidecar built on [kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake). **The backend itself is not implemented yet.** `adapter/` and `internal/` are empty; what exists is the feasibility spike.

## Spike (issue #3)

[`docs/spikes/kfake-feasibility.md`](../../docs/spikes/kfake-feasibility.md) holds the verdicts and the recommendation. The executable evidence lives here:

- `spike/`: Go tests exercising kfake's public API with franz-go. Run with `go test ./...`.
- `spike/transportfault/`: the `ListenFn` wrapper that implements an after-apply disconnect or dropped response, which kfake's own `Fault` and `ControlKey` cannot.
- `cmd/spike-broker/`: a throwaway kfake process used by the Java client spike in `kestrel-spikes/`. It is not the sidecar and defines no control protocol.

This is exploratory code. Once the backend exists, `adapter/` is the only package that should import kfake; `spike/` and `cmd/spike-broker/` are exceptions and should be removed or folded into the backend's tests.

## Requirements

kfake requires **Go 1.26**. `go.mod` is the single source of truth, and CI reads the Go version from it. kfake is pre-1.0 and versioned by pseudo-version, so its API can change; keep it pinned.

## Layout

- `cmd/kestrel-kfake/`: sidecar entry point (skeleton)
- `adapter/`: translation from KESTREL semantics to kfake primitives
  - `adapter/requestmatch/`: request identity and occurrence counting (ADR-0005). Rules are armed ahead of time and matched inside the request loop. It exposes `Subscribe` so the observation model shares its request identity.
- `internal/`: implementation details (empty)
- `spike/`, `cmd/spike-broker/`: spike code, see above

## Next steps

1. Build the observation model on `requestmatch`'s request identity (#6).
2. Author the control protocol in `kestrel-protocol` from the spike's findings.
3. Implement the backend and pass the Go counterpart of the shared contract suite before advertising any capability.
