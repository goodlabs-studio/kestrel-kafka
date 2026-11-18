# Admission reference models (#130)

An executable model of the remote-control admission protocol in `docs/design/remote-control-foundation.md`
(section 6.3), used to validate the design **before** any host exists. It is experimental and disposable:
design validation, not production code. It is outside the Gradle build and CI.

```text
cd kestrel-spikes/admission-model && go vet ./... && go test ./...      # about two minutes
```

- `model.go`: the host's admission state machine, an adversarial network, and a backend that can end applied,
  not applied or uncertain; the invariants I1 to I10; breadth-first exhaustive exploration within bounds.
- `model_test.go`: exhaustive checks of the correct host, a test that **each deliberately flawed host is caught**,
  seeded long random schedules, and the scripted race from the design review.

Limits: bounded; admission and conflict boundaries only; no gRPC, clocks, quotas or credential proof.

**Status.** Experimental design spikes written in Go for a standalone exercise; there is no architectural requirement for Go here, and KESTREL's control plane is Java. They exist to find protocol flaws, not to become a second implementation of the protocol: the invariants and adversarial scenarios are to be translated into Java contract tests when the Java host is implemented.

Two models live here:

- **keyed** (`keyed.go`, `keyed_test.go`): the **public** retry-safety contract of ADR-0017, idempotency keys with
  retained records, a per-session cap that refuses rather than evicts, boundary locks, uncertain effects, session end
  and host crash; invariants K1 to K11 (including that termination is never refused for capacity and that lifecycle commands take part in request-identity validation); twelve flawed hosts, all caught.
- **stream** (`model.go`, `model_test.go`): the earlier stream, sequence and epoch protocol, kept as an internal
  alternative; invariants I1 to I10; thirteen flawed hosts, all caught.
