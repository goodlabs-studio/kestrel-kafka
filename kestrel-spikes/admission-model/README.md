# Admission reference model (#130)

An executable model of the remote-control admission protocol in `docs/design/remote-control-foundation.md`
(section 6.3), used to validate the design **before** any host exists. It is experimental and disposable:
design validation, not production code. It is outside the Gradle build and CI.

```text
cd kestrel-spikes/admission-model && go vet ./... && go test ./...      # about half a minute
```

- `model.go`: the host's admission state machine, an adversarial network, and a backend that can end applied,
  not applied or uncertain; the invariants I1 to I9; breadth-first exhaustive exploration within bounds.
- `model_test.go`: exhaustive checks of the correct host, a test that **each deliberately flawed host is caught**,
  seeded long random schedules, and the scripted race from the design review.

Limits: bounded; admission and conflict boundaries only; no gRPC, clocks, quotas or credential proof.
