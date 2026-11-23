package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Required of a backend that advertises {@link CoreCapabilities#CLUSTER_TLS} (D6-07, D6-08): the data-plane
 * endpoints speak TLS with the certificate the caller supplied, a client that trusts it is served and its
 * frames are still observed and attributed, and every failure a client can have with a certificate (an
 * authority it does not trust, another host, an expired one, no TLS at all) is a real failure of that
 * client, with nothing served and nothing recorded as a request.
 *
 * <p>The evidence is an unmodified Kafka client, supplied by the backend's test class as a {@link TlsClient}
 * (the contract suite knows no client). A backend that advertises the capability without one fails.
 */
public interface TlsContract extends ObservationFixture {

    /** What a client saw when it tried to produce one record over a connection it set up as described. */
    record TlsAttempt(boolean succeeded, boolean handshakeFailure, String detail) {
        public static TlsAttempt ok() {
            return new TlsAttempt(true, false, "");
        }

        public static TlsAttempt handshakeFailed(String detail) {
            return new TlsAttempt(false, true, detail);
        }

        public static TlsAttempt failed(String detail) {
            return new TlsAttempt(false, false, detail);
        }
    }

    /** An unmodified Kafka client of the cluster, configured the way a user configures TLS. */
    interface TlsClient {
        /**
         * Produces one record to {@code contract-topic} over TLS, trusting only {@code trustedCertificatePem}.
         * With {@code verifyHostname} the client checks the certificate against the address it connected to.
         */
        TlsAttempt produce(ClusterSession session, String trustedCertificatePem, boolean verifyHostname);

        /** Produces one record without TLS, to the same address. */
        TlsAttempt producePlaintext(ClusterSession session);
    }

    default Optional<TlsClient> tlsClient() {
        return Optional.empty();
    }

    private void assumeTlsAdvertised() {
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(CoreCapabilities.CLUSTER_TLS),
                "cluster.security.tls is not advertised, so its contract does not apply");
    }

    private TlsClient requireClient() {
        return tlsClient().orElseThrow(() -> new AssertionError(
                "the backend advertises cluster.security.tls but its test class supplies no TlsClient to prove it"));
    }

    private ClusterSpecification tlsSpec(String fixture) {
        return sampleSpec().withSecurity(ClusterSecurity.withTls(TlsFixtures.settings(fixture)));
    }

    private static List<ScenarioEvent.RequestObserved> produces(List<ScenarioEvent> events) {
        return events.stream()
                .filter(ScenarioEvent.RequestObserved.class::isInstance)
                .map(ScenarioEvent.RequestObserved.class::cast)
                .filter(r -> r.api().equals(KnownKafkaIds.PRODUCE))
                .collect(Collectors.toList());
    }

    @Test
    default void aSessionWithTlsDerivesAndNeedsTheCapability() {
        assertThat(tlsSpec("good").derivedRequirements())
                .extracting(r -> r.id())
                .contains(CoreCapabilities.CLUSTER_TLS);
        assertThat(sampleSpec().derivedRequirements())
                .extracting(r -> r.id())
                .doesNotContain(CoreCapabilities.CLUSTER_TLS);
    }

    @Test
    default void aClientThatTrustsTheCertificateIsServedAndItsFramesAreObservedAndAttributed() {
        assumeTlsAdvertised();
        TlsClient client = requireClient();
        try (ClusterSession session = createBackend().start(tlsSpec("good"))) {
            assertThat(session.runtimeCapabilities().supports(CoreCapabilities.CLUSTER_TLS)).isTrue();
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            TlsAttempt attempt = client.produce(session, TlsFixtures.certificate("good"), true);

            assertThat(attempt.succeeded()).as("a client that trusts the certificate is served: %s", attempt.detail()).isTrue();
            assertThat(probe.awaitMatching(
                            seen -> produces(seen).stream().anyMatch(r -> responded(seen, r)), observationTimeout()))
                    .as("the Produce sent through TLS was observed and its response attributed to it: "
                            + "frames are plaintext to the recorder")
                    .isTrue();
            EventTrace trace = EventTrace.snapshot(probe.events());
            assertThat(trace.requests().stream().filter(v -> v.request().api().equals(KnownKafkaIds.PRODUCE) && v.response().isPresent()))
                    .isNotEmpty();
        }
    }

    private static boolean responded(List<ScenarioEvent> seen, ScenarioEvent.RequestObserved request) {
        return seen.stream().anyMatch(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(request.requestId()));
    }

    @Test
    default void aClientThatTrustsAnotherAuthorityFailsTheHandshakeAndNothingIsServed() {
        assumeTlsAdvertised();
        TlsClient client = requireClient();
        try (ClusterSession session = createBackend().start(tlsSpec("good"))) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            TlsAttempt attempt = client.produce(session, TlsFixtures.certificate("other"), true);

            assertThat(attempt.succeeded()).as("an untrusted certificate is never a success").isFalse();
            assertThat(attempt.handshakeFailure()).as("it is a TLS failure of the client: %s", attempt.detail()).isTrue();
            assertNoProduce(session, probe, client);
        }
    }

    @Test
    default void aCertificateIssuedForAnotherHostFailsHostnameVerificationAndOnlyThat() {
        assumeTlsAdvertised();
        TlsClient client = requireClient();
        try (ClusterSession session = createBackend().start(tlsSpec("wrong-host"))) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            TlsAttempt verified = client.produce(session, TlsFixtures.certificate("wrong-host"), true);
            assertThat(verified.succeeded()).as("the host name does not match the certificate").isFalse();
            assertThat(verified.handshakeFailure()).as(verified.detail()).isTrue();
            assertThat(produces(probe.events())).as("nothing was served to the client that refused the host").isEmpty();

            TlsAttempt unverified = client.produce(session, TlsFixtures.certificate("wrong-host"), false);
            assertThat(unverified.succeeded())
                    .as("the same certificate serves a client that does not verify the host: the host was the only failure: %s", unverified.detail())
                    .isTrue();
        }
    }

    @Test
    default void anExpiredCertificateFailsTheHandshake() {
        assumeTlsAdvertised();
        TlsClient client = requireClient();
        try (ClusterSession session = createBackend().start(tlsSpec("expired"))) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            TlsAttempt attempt = client.produce(session, TlsFixtures.trustAnchor("expired"), true);

            assertThat(attempt.succeeded()).isFalse();
            assertThat(attempt.handshakeFailure()).as(attempt.detail()).isTrue();
            assertThat(produces(probe.events())).isEmpty();
        }
    }

    @Test
    default void aPlaintextClientIsNeverServedByATlsEndpoint() {
        assumeTlsAdvertised();
        TlsClient client = requireClient();
        try (ClusterSession session = createBackend().start(tlsSpec("good"))) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            TlsAttempt attempt = client.producePlaintext(session);

            assertThat(attempt.succeeded()).as("plaintext on a TLS endpoint is never served").isFalse();
            assertNoProduce(session, probe, client);
        }
    }

    @Test
    default void thePrivateKeyAppearsInNoEventAndNoCapability() {
        assumeTlsAdvertised();
        TlsClient client = requireClient();
        try (ClusterSession session = createBackend().start(tlsSpec("good"))) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            client.produce(session, TlsFixtures.certificate("good"), true);
            client.produce(session, TlsFixtures.certificate("other"), true);
            probe.awaitMatching(seen -> !produces(seen).isEmpty(), observationTimeout());

            String key = TlsFixtures.privateKey("good");
            String body = key.lines().filter(l -> !l.startsWith("-----")).collect(Collectors.joining());
            assertThat(String.valueOf(probe.events())).doesNotContain(body);
            assertThat(String.valueOf(session.runtimeCapabilities())).doesNotContain(body);
            assertThat(String.valueOf(session.bootstrapEndpoints())).doesNotContain(body);
            assertThat(String.valueOf(tlsSpec("good"))).as("the specification never prints its key").doesNotContain(body);
        }
    }

    /**
     * After a refused attempt, one successful request still produces exactly one Produce in the trace: the
     * refused client sent no request the recorder could have seen, so nothing was served and nothing leaked.
     */
    private void assertNoProduce(ClusterSession session, ObservationProbe probe, TlsClient client) {
        TlsAttempt control = client.produce(session, TlsFixtures.certificate("good"), true);
        if (control.succeeded()) {
            assertThat(probe.awaitMatching(seen -> produces(seen).size() >= 1, observationTimeout())).isTrue();
            assertThat(produces(probe.events()))
                    .as("the refused client contributed no Produce: only the control request is in the trace")
                    .hasSize(1);
        } else {
            // A backend whose certificate no client can trust has nothing to compare with; nothing was served.
            assertThat(produces(probe.events())).isEmpty();
        }
    }
}
