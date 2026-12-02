# Hold a request or withhold a response

**Problem.** An experiment needs an in-flight request to remain outstanding while the harness inspects state or makes another intervention. A sleep cannot establish that the request is actually held.

**Given / when / then.** Arm a before-apply request hold, start Produce asynchronously, wait for the hold, read the log end, release it and await both client completion and recorded resolution. Before release the log end is zero; afterwards it is one.

**Implementation.** These are executable excerpts from [hold_test.go](../../../kestrel-tests/remote-go/conformance/hold_test.go), using the conformance fixture, not an SDK. See [imperative control](../using/imperative.md).

```go
--8<-- "kestrel-tests/remote-go/conformance/hold_test.go:request-hold"
```

A response hold reverses the key state condition: the effect has already occurred while the client is still waiting.

```go
--8<-- "kestrel-tests/remote-go/conformance/hold_test.go:response-hold"
```

**Verification and limits.** Wait for the actual hold, not an arbitrary delay. Release is a separate operation with its own outcome; validate resolution rather than assuming it succeeded. A connection loss may discard a held request; a late release must report the disposition, not apply it again. These tests establish the specific hold capability and state boundary, not global traffic quiescence or real-Kafka parity.
