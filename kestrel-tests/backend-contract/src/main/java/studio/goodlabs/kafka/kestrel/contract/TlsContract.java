// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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

    /** Replacing the certificate the TLS endpoints present, at runtime (ask 11). */
    studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId REPLACE_TLS_CERTIFICATE =
            new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("cluster.mutation.replace-tls-certificate");

    /** The TLS handshake counters of the connection stats witness (ask 11). */
    studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId TLS_HANDSHAKES =
            new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("state.field.connection-stats.tls-handshakes");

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
            EventTrace trace = ObservationAsserts.validTrace(probe.events());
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

    /** The handshakes of every broker, summed: completed, failed and accepted, as the connection stats witness reports them. */
    private long[] handshakes(ClusterSession session) {
        var snapshot = session.state().snapshot(new studio.goodlabs.kafka.kestrel.domain.state.StateRequest(
                new studio.goodlabs.kafka.kestrel.domain.state.StateQuery.ConnectionStats(java.util.Set.of()),
                studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee.UNORDERED));
        assertThat(snapshot.answer()).isInstanceOf(studio.goodlabs.kafka.kestrel.domain.state.StateAnswer.Present.class);
        var value = (studio.goodlabs.kafka.kestrel.domain.state.StateValue.ConnectionStatsValue)
                ((studio.goodlabs.kafka.kestrel.domain.state.StateAnswer.Present) snapshot.answer()).value();
        long completed = 0;
        long failed = 0;
        long accepted = 0;
        for (var counts : value.brokers().values()) {
            completed += counts.tlsHandshakesCompleted().orElseThrow(() -> new AssertionError(
                    "the backend advertises the TLS handshake counters but does not report them"));
            failed += counts.tlsHandshakesFailed().orElseThrow(() -> new AssertionError(
                    "the backend advertises the TLS handshake counters but does not report them"));
            accepted += counts.accepted();
        }
        assertThat(completed + failed).as("a handshake is counted once per admitted connection").isLessThanOrEqualTo(accepted);
        return new long[] {completed, failed, accepted};
    }

    /** The counters once {@code condition} holds, read again until it does (the broker counts a handshake when its read returns). */
    private long[] handshakesWhen(ClusterSession session, java.util.function.Predicate<long[]> condition) {
        long deadline = System.nanoTime() + observationTimeout().toNanos();
        long[] seen = handshakes(session);
        while (!condition.test(seen) && System.nanoTime() < deadline) {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while waiting for the handshake counters", e);
            }
            seen = handshakes(session);
        }
        return seen;
    }

    /**
     * The TLS handshakes a broker's connections made (ask 11), witnessed as fields of its connection stats: a client that trusts the
     * certificate completes one, and a client that distrusts it, and one that speaks plaintext to the endpoint, each fail one and
     * never complete it. A failure is never counted as a completion, and a handshake is counted once per admitted connection.
     */
    @Test
    default void theTlsHandshakesAreCountedAsCompletedOrFailedAndAFailureIsNeverACompletion() {
        assumeTlsAdvertised();
        Assumptions.assumeTrue(createBackend().capabilities().supports(TLS_HANDSHAKES), TLS_HANDSHAKES + " is not advertised");
        TlsClient client = requireClient();
        try (ClusterSession session = createBackend().start(tlsSpec("good"))) {
            long[] none = handshakes(session);
            assertThat(none[0] + none[1]).as("nothing has connected, so no handshake is counted").isZero();

            assertThat(client.produce(session, TlsFixtures.certificate("good"), true).succeeded()).isTrue();
            long[] served = handshakesWhen(session, c -> c[0] >= 1);
            assertThat(served[0]).as("a client that trusts the certificate completes a handshake").isGreaterThanOrEqualTo(1);
            assertThat(served[1]).as("and none failed").isZero();

            assertThat(client.produce(session, TlsFixtures.certificate("other"), true).handshakeFailure()).isTrue();
            long[] distrusted = handshakesWhen(session, c -> c[1] >= 1);
            assertThat(distrusted[1]).as("a client that distrusts the certificate fails a handshake").isGreaterThanOrEqualTo(1);
            assertThat(distrusted[0]).as("and no completion is added for it").isEqualTo(served[0]);

            client.producePlaintext(session);
            long[] plaintext = handshakesWhen(session, c -> c[1] > distrusted[1]);
            assertThat(plaintext[1]).as("plaintext on a TLS endpoint is a failed handshake").isGreaterThan(distrusted[1]);
            assertThat(plaintext[0]).as("and never a completed one").isEqualTo(served[0]);
        }
    }

    /**
     * A runtime certificate replacement (ask 11): the endpoints present the new certificate to every connection accepted from then
     * on, so a client that trusted the old one is refused at the handshake and one that trusts the new one is served, with the cluster
     * otherwise untouched (the same topic is produced to). The private key is write-only: the mutation's text holds neither key nor
     * certificate. On a cluster that does not terminate TLS there is no certificate to replace, and that is an error, never a no-op.
     */
    @Test
    default void aReplacedCertificateIsPresentedToNewConnectionsAndAClusterWithoutTlsHasNoneToReplace() {
        assumeTlsAdvertised();
        Assumptions.assumeTrue(createBackend().capabilities().supports(REPLACE_TLS_CERTIFICATE), REPLACE_TLS_CERTIFICATE + " is not advertised");
        TlsClient client = requireClient();
        studio.goodlabs.kafka.kestrel.domain.cluster.TlsSettings other = TlsFixtures.settings("other");
        var swap = new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.ReplaceTlsCertificate(
                other.certificateChainPem(), other.privateKeyPem());
        assertThat(swap.toString()).as("the key is write-only").doesNotContain("PRIVATE KEY").doesNotContain(other.privateKeyPem());
        assertThat(swap.requiredCapabilities()).contains(REPLACE_TLS_CERTIFICATE, CoreCapabilities.CLUSTER_TLS);

        try (ClusterSession session = createBackend().start(tlsSpec("good"))) {
            assertThat(client.produce(session, TlsFixtures.certificate("good"), true).succeeded())
                    .as("before the replacement the endpoint presents the certificate it started with").isTrue();
            assertThat(client.produce(session, TlsFixtures.certificate("other"), true).handshakeFailure()).isTrue();

            session.mutations().execute(swap);

            TlsAttempt trustsNew = client.produce(session, TlsFixtures.certificate("other"), true);
            assertThat(trustsNew.succeeded())
                    .as("a client that trusts the new certificate is served by a connection accepted after the replacement: %s", trustsNew.detail())
                    .isTrue();
            TlsAttempt trustsOld = client.produce(session, TlsFixtures.certificate("good"), true);
            assertThat(trustsOld.succeeded()).as("the old certificate is no longer presented").isFalse();
            assertThat(trustsOld.handshakeFailure()).as(trustsOld.detail()).isTrue();
        }
        try (ClusterSession plain = createBackend().start(sampleSpec())) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> plain.mutations().execute(swap))
                    .as("a cluster that does not terminate TLS has no certificate to replace")
                    .isInstanceOf(studio.goodlabs.kafka.kestrel.application.port.out.BackendError.class);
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
