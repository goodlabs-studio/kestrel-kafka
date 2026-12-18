# bindingsession

The reusable session machinery of a Go consumer that binds its own implementation to a reusable KESTREL experiment (the host-driven binding session of
`kestrel.remote.v1`, feature `scenario.binding-session.v1`), as a Go module of its own:
`github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession`. It depends on the generated bindings (`remotev1`) and gRPC, and on
nothing of any product.

It carries what every binding consumer must otherwise write the same way: the session stream and its handshake, the journal (each delivery is journaled
before it is acknowledged and acknowledged before the consumer acts), reattachment at a higher epoch with `Resume` from the journal, fencing,
delivery acknowledgement, the reconciliation of an invocation that was delivered again (it is answered from the journal, never performed twice), pings
answered while an operation runs, and cancellation and cleanup (what is in flight is told to stop and waited for within a bound, the clients are released
once, and `Closed` is sent only when both are resolved). The consumer supplies its operations, its product's `Open` and `Release`, and its product actions.

- **Not a Go SDK.** It has no published API and no promise beyond the protocol it implements. It is version-aligned with the host that serves it: use the
  copy that travels in the same pinned distribution as the host and the `remotev1` bindings you run against.
- **Not published.** No version is tagged and nothing is pushed to a module proxy. A consumer resolves it, like `remotev1`, with a `replace` to the
  directory of the pin (`repo/studio/goodlabs/kafka/kestrel/kestrel-remote-go-binding-session/<version>/bindingsession`), pointing its `remotev1` requirement
  at the copy the same pin carries.
- The reference product that uses it (an order publisher on an unmodified Kafka client) is `kestrel-tests/remote-go/reference-binding`: test code, kept
  apart from this package on purpose.
