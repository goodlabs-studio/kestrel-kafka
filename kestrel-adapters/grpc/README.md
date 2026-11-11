# adapters/grpc

Driven adapter: implements the application's backend ports (`ClusterBackend`, `ClusterSession` and its ports) by calling a backend sidecar over gRPC.

**Not implemented yet.** It follows the first vertical slice; see [`kestrel-protocol`](../../kestrel-protocol/README.md). This is the only module allowed to use generated protobuf and gRPC types, and the only place domain types are mapped to and from them.
