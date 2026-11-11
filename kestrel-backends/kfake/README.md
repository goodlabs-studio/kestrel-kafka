# kfake backend (Go)

The initial simulator backend: a Go sidecar built on [kfake](https://github.com/twmb/franz-go/tree/master/pkg/kfake). **Skeleton only.** It does not import kfake or franz-go yet.

This is the only place in the repository that may import them. The Java core reaches it through `kestrel-adapters/grpc`; Kafka clients connect to the brokers it starts directly over TCP.

## Next steps (first vertical slice)

1. Spike: determine which request lifecycle points kfake's public API can support (`ControlKey`, `Fault`, `SleepControl`, leader moves). In particular, whether "apply, then disconnect before the response" is possible. Prefer narrowly scoped upstream hooks over a fork.
2. Author the control protocol in `kestrel-protocol`.
3. Implement the Go side of the backend contract and pass the Go counterpart of the shared contract suite.

## Layout

- `cmd/kestrel-kfake/`: sidecar entry point
- `adapter/`: translation from KESTREL semantics to kfake primitives
- `internal/`: implementation details
