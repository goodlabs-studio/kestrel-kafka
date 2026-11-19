# kestrel-host

The Java host of the remote control API (ADR-0017, B1, #54): it owns a `BackendRegistry` and serves the versioned consumer contract `kestrel.remote.v1` over gRPC on loopback, so a test written in any language opens a cluster, reaches it with its own Kafka client, reads what was observed and releases it, through plain generated bindings. Java owns the semantics: each command maps onto the same `OpenCluster` and `ClusterHandle` the Java API uses.

- **Walking skeleton.** Sessions (create, close, finish), one observation stream with cursors, a bounded await, `Operation.Get`, idempotency keys, credential verifiers, required features, typed errors. Faults, holds, witnesses, topology, remote scenario execution, shared mode and TLS are not built.
- **Child mode.** `HostMain` reads `sha-256:<hex>` (the launcher's credential verifier) on standard input, prints `kestrel-host-ready address=<host:port> instance=<id> protocol=kestrel.remote.v1`, and exits 0 when standard input ends, after releasing every cluster. Options: `--max-sessions`, `--max-records`, `--max-finish-events` lower the advertised limits.
- **Not published.** No verification entry in `kestrel-dist` yet. `:kestrel-host:hostAllJar` is a self-contained jar that travels only in a pin (`docs/development/pinned-consumption.md`).
- **Verification.** `HostContractTest` and the Go suite in `kestrel-tests/remote-go` implement the same catalogue of contract ids (`contracts/contracts.tsv`).
