# remotev1

The generated Go stubs of `kestrel.remote.v1` (`kestrel-protocol/src/main/proto/kestrel/remote/v1/remote.proto`), as a Go module of
their own: `github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1`. It depends on gRPC and protobuf only, so a Go
consumer of the remote API (a proxy test harness, for one) takes the client and message types without the conformance suite or franz-go.

- The files are generated: `./gradlew :kestrel-tests:remote-go:generateRemoteBindings` writes them and
  `:kestrel-tests:remote-go:checkRemoteBindings` fails the build when they are stale. Never edit them by hand.
- The API is **Experimental** and pre-1.0 (ADR-0017 accepted it, the extensions on 2026-11-27): its messages may still change incompatibly, and the module carries no compatibility promise.
- **Not published.** No version is tagged and nothing is pushed to a module proxy: a consumer resolves it through a `replace` to a
  checkout or to the contents of a development pin until publication is authorised (#122). A permanent module version, and a pin
  hosted at a stable address, wait for that decision.
