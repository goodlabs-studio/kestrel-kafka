# Spike: can KESTREL observe and attribute frames under TLS?

Status: answered, S7a (#66, #67, D6-07, D6-08). Evidence: `adapter/cluster/tls_visibility_test.go`.

## Question

The transport view (ADR-0006, ADR-0013) records `ResponseWritten` and `ConnectionClosed` and attributes
frames to request ids by reading the bytes of every connection through a wrapper over the cluster's
listener. The design baseline said TLS frame visibility was unproven: kfake applies its TLS option after
the listener it is given (`tls.NewListener(ListenFn(...), cfg)`), so a `ListenFn` wrapper would see
ciphertext.

## Answer

- **Refuted for kfake's own TLS option.** With `kfake.TLS(cfg)` and our `ListenFn`, a TLS client is served
  but the transport collects no frame and attributes no response; requests the engine handled have no frame
  to claim and are reported as defects. Used as is, TLS would fail the observation closed, never open
  (`TestKfakesOwnTLSOptionHidesTheFramesFromTheTransport`).
- **Proven for TLS terminated by the transport.** KESTREL does not pass `kfake.TLS`. The wrapper's
  `Accept` wraps the accepted socket in `tls.Server` before creating the connection the frame view reads, so
  what kfake reads and what the transport collects are plaintext frames. A Produce over TLS is observed and
  its response attributed with no defect (`TestTLSTerminatedByTheTransportKeepsFramesObservableAndAttributed`),
  and the real-sidecar `TlsContract` shows the same with an unmodified Kafka client.

## Consequences and limits

- The handshake runs on the first read, inside kfake's reader of that connection: a failed handshake is a
  failed read, the connection closes with reason `PEER` and no request is ever recorded for it.
- A reset is set on the socket under the TLS layer (`rawConn`), not on the TLS connection.
- The sidecar's own probes dial its listener with verification off: the peer is the listener this process
  opened, and the probe carries no client traffic.
- The caller supplies the certificate chain and key (`TlsSettings`); KESTREL mints nothing, so a bad
  certificate is the caller's choice. Mutual TLS, protocol-version and cipher refusals and a fault rule for
  the handshake are not provided (D6-08 stays Partial).
