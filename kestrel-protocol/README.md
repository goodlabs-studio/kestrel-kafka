# kestrel-protocol

Reserved for the language-neutral control-plane schema (Protocol Buffers / gRPC) that lets the Java core talk to a backend running in another process, such as the Go kfake sidecar.

**Nothing is defined here yet, on purpose.** Writing the messages now would create a second, premature copy of the domain model. They are authored in the first vertical slice, after the Java ports have been exercised against a stub and kfake's request-interception hooks have been validated.

## Rules (already enforced)

- The schema is an **infrastructure contract**, not the domain model. Generated types never cross into `kestrel-domain`, `kestrel-application` or `kestrel-scenarios`.
- Only `kestrel-adapters/grpc` and the Go backend may depend on this module. The ArchUnit rule `only_the_grpc_adapter_touches_transport_types` fails the build otherwise.
- Domain to protobuf mapping lives in exactly one place, the gRPC adapter.
- A backend written in Java can implement the application's ports directly and never touch this module.
- The control plane carries setup, rules, mutations, observations and results. It never carries Kafka request traffic: the system under test talks to simulated brokers over ordinary TCP.
