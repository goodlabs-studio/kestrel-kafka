package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;

/**
 * Proves the TLS contract is not vacuous (D6-07, D6-08): a simulated backend and client that depart from it in
 * exactly one way fail at least one contract test, and the flawless one fails none. The simulation applies what a
 * Kafka client does with the certificate a session serves (trust, host, validity), over the observing double, so
 * the departures are about the backend (serving anyone, hiding frames), not about the real client.
 */
class TlsContractBitesTest {

    enum Flaw {
        NONE,
        /** The backend serves a client whatever it trusts. */
        SERVES_UNTRUSTED,
        /** The backend lets a certificate for another host through. */
        IGNORES_HOST,
        /** The backend serves with a certificate that expired. */
        IGNORES_EXPIRY,
        /** The backend also serves plaintext on the TLS endpoint. */
        SERVES_PLAINTEXT,
        /** A served request is not observed: the transport saw only ciphertext. */
        FRAMES_HIDDEN,
        /** No handshake is ever counted. */
        HANDSHAKES_NEVER_COUNTED,
        /** A failed handshake is counted as a completed one. */
        FAILED_HANDSHAKE_COUNTED_AS_COMPLETED,
        /** A plaintext connection to the TLS endpoint is not counted as a failed handshake. */
        PLAINTEXT_NOT_COUNTED,
        /** A completed handshake is counted twice. */
        COMPLETION_COUNTED_TWICE
    }

    private static final String GOOD = TlsFixtures.certificate("good");
    private static final String WRONG_HOST = TlsFixtures.certificate("wrong-host");
    private static final String EXPIRED = TlsFixtures.certificate("expired");

    private static TlsContract contractFor(Flaw flaw, boolean advertised) {
        Set<CapabilityId> ids = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        if (advertised) {
            ids.add(CoreCapabilities.CLUSTER_TLS);
            ids.add(TlsContract.TLS_HANDSHAKES);
            ids.add(BrokerAvailabilityContract.CONNECTION_STATS);
        }
        ObservingBackend inner = new ObservingBackend(ids, 128, ObservingBackend.Flaw.NONE);
        Map<String, String> served = new ConcurrentHashMap<>();
        ClusterBackend backend = new ClusterBackend() {
            @Override
            public BackendCapabilities capabilities() {
                return inner.capabilities();
            }

            @Override
            public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
                return inner.preflight(spec, required);
            }

            @Override
            public ClusterSession start(ClusterSpecification spec) {
                ClusterSession session = inner.start(spec);
                spec.security().tls().ifPresent(tls -> served.put(session.id().value(), tls.certificateChainPem()));
                return session;
            }
        };
        TlsContract.TlsClient client = new TlsContract.TlsClient() {
            @Override
            public TlsContract.TlsAttempt produce(ClusterSession session, String trusted, boolean verifyHostname) {
                String presented = served.get(session.id().value());
                if (flaw != Flaw.HANDSHAKES_NEVER_COUNTED) {
                    boolean completes = (trusted.equals(presented) || trusted.equals(TlsFixtures.trustAnchor("expired")) && presented.equals(EXPIRED))
                            && !(verifyHostname && presented.equals(WRONG_HOST)) && !presented.equals(EXPIRED);
                    boolean counted = completes || flaw == Flaw.FAILED_HANDSHAKE_COUNTED_AS_COMPLETED;
                    inner.recordTlsHandshake(session, counted);
                    if (completes && flaw == Flaw.COMPLETION_COUNTED_TWICE) {
                        inner.recordTlsHandshakeAgain(session, true);
                    }
                }
                boolean trusts = trusted.equals(presented) || trusted.equals(TlsFixtures.trustAnchor("expired")) && presented.equals(EXPIRED);
                if (!trusts && flaw != Flaw.SERVES_UNTRUSTED) {
                    return TlsContract.TlsAttempt.handshakeFailed("PKIX path building failed");
                }
                if (verifyHostname && presented.equals(WRONG_HOST) && flaw != Flaw.IGNORES_HOST) {
                    return TlsContract.TlsAttempt.handshakeFailed("No subject alternative names matching");
                }
                if (presented.equals(EXPIRED) && flaw != Flaw.IGNORES_EXPIRY) {
                    return TlsContract.TlsAttempt.handshakeFailed("NotAfter: expired");
                }
                if (flaw != Flaw.FRAMES_HIDDEN) {
                    inner.traffic().sendRequest(session);
                }
                return TlsContract.TlsAttempt.ok();
            }

            @Override
            public TlsContract.TlsAttempt producePlaintext(ClusterSession session) {
                if (flaw != Flaw.HANDSHAKES_NEVER_COUNTED && flaw != Flaw.PLAINTEXT_NOT_COUNTED) {
                    inner.recordTlsHandshake(session, false);
                }
                if (flaw == Flaw.SERVES_PLAINTEXT) {
                    inner.traffic().sendRequest(session);
                    return TlsContract.TlsAttempt.ok();
                }
                return TlsContract.TlsAttempt.failed("connection closed by the broker");
            }
        };
        return new TlsContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<TlsClient> tlsClient() {
                return Optional.of(client);
            }

            @Override
            public Optional<ObservationTraffic> observationTraffic() {
                return Optional.of(inner.traffic());
            }

            @Override
            public java.time.Duration observationTimeout() {
                return java.time.Duration.ofMillis(400);
            }
        };
    }

    private static List<String> failures(Flaw flaw, boolean advertised) throws IllegalAccessException {
        TlsContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : TlsContract.class.getDeclaredMethods()) {
            if (!method.isAnnotationPresent(Test.class)) {
                continue;
            }
            try {
                method.invoke(contract);
            } catch (InvocationTargetException e) {
                if (!(e.getCause() instanceof TestAbortedException)) {
                    failed.add(method.getName() + ": " + e.getCause().getMessage());
                }
            }
        }
        return failed;
    }

    @Test
    void aFlawlessSimulationFailsNoContractTest() throws Exception {
        assertThat(failures(Flaw.NONE, true)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = Flaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(Flaw flaw) throws Exception {
        assertThat(failures(flaw, true)).as("a backend that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatDoesNotAdvertiseTlsIsAskedForNothingButWhatNeedsNoBackend() throws Exception {
        // Only the derivation test applies without the capability: it needs the specification, not a backend.
        assertThat(failures(Flaw.NONE, false)).isEmpty();
    }
}
