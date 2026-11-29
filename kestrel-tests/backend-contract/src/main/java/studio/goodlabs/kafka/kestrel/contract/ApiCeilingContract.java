// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;

/**
 * Required of a backend that advertises {@code cluster.mutation.set-api-version-ceiling}: a ceiling lowers the maximum version
 * of an API that a broker <em>advertises</em>, and nothing else (ADR-0015 amendment, "advertised ceilings"). The answer to a
 * request written by hand on the wire is the witness:
 *
 * <ul>
 *   <li>a ceiling for one broker lowers what that broker advertises and leaves the others at the native maximum; a ceiling for
 *       the cluster reaches every broker, the broker's own deciding where both exist;
 *   <li>a ceiling never <em>raises</em> a maximum: one above the native maximum changes nothing;
 *   <li>it is advertised and never enforced: a request above the advertised maximum, of a version the backend natively
 *       supports, is still answered;
 *   <li>it closes no connection, and removing it restores the native maximum;
 *   <li>a broker the cluster does not have is an error, never a no-op.
 * </ul>
 */
public interface ApiCeilingContract extends ObservationFixture {

    CapabilityId SET_CEILING = new CapabilityId("cluster.mutation.set-api-version-ceiling");

    int PRODUCE = 0;
    int METADATA = 3;

    /** How a backend's test class reads what a broker advertises and sends a request above it, by hand on the wire. */
    interface ApiVersionsTraffic {

        /** The maximum version of {@code api} that the broker at {@code broker} (an index into the bootstrap addresses) advertises, empty if none. */
        OptionalInt advertisedMax(ClusterSession session, int broker, int api);

        /** Whether the broker answers a Metadata request of version 5 (above a ceiling of 3, natively supported) with its brokers. */
        boolean answersMetadataVersion5(ClusterSession session, int broker);

        /** The top-level error code of the broker's answer to an ApiVersions request written by hand. */
        int apiVersionsErrorCode(ClusterSession session, int broker);

        /** Whether a connection opened before now still serves an ordinary request. */
        boolean liveConnectionStillServes(ClusterSession session);
    }

    default Optional<ApiVersionsTraffic> apiVersionsTraffic() {
        return Optional.empty();
    }

    java.util.regex.Pattern HANDSHAKE_FAULT = java.util.regex.Pattern.compile("fault\\.before-apply\\.error\\.api-18\\.code-(\\d+)");

    /** Whether this contract applies to a capability. */
    static boolean isCeilingId(CapabilityId id) {
        return id.equals(SET_CEILING) || HANDSHAKE_FAULT.matcher(id.value()).matches();
    }

    private ApiVersionsTraffic requireTraffic2() {
        return apiVersionsTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises API version ceilings but its test class supplies no ApiVersionsTraffic to prove it"));
    }

    private static ClusterSpecification twoBrokers() {
        return new ClusterSpecification(2, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
    }

    private static ClusterMutation ceiling(Integer broker, int api, Integer max) {
        return new ClusterMutation.SetApiVersionCeiling(
                broker == null ? Optional.empty() : Optional.of(new BrokerId(broker)),
                KafkaApiKey.of(api),
                max == null ? OptionalInt.empty() : OptionalInt.of(max));
    }

    @Test
    default void aCeilingLowersTheAdvertisedMaximumPerBrokerAndClusterWideAndNeverRaisesOrEnforces() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(SET_CEILING), "no API version ceiling is advertised");
        ApiVersionsTraffic traffic = requireTraffic2();
        try (ClusterSession session = createBackend().start(twoBrokers())) {
            int native0 = traffic.advertisedMax(session, 0, PRODUCE).orElseThrow();
            assertThat(native0).as("the native maximum is above the ceilings this contract sets").isGreaterThan(7);
            assertThat(traffic.advertisedMax(session, 1, PRODUCE)).as("both brokers start native").hasValue(native0);

            session.mutations().execute(ceiling(0, PRODUCE, 5));
            assertThat(traffic.advertisedMax(session, 0, PRODUCE)).as("broker 0 advertises its own ceiling").hasValue(5);
            assertThat(traffic.advertisedMax(session, 1, PRODUCE)).as("broker 1 is untouched").hasValue(native0);

            session.mutations().execute(ceiling(null, PRODUCE, 7));
            assertThat(traffic.advertisedMax(session, 1, PRODUCE)).as("the cluster ceiling reaches broker 1").hasValue(7);
            assertThat(traffic.advertisedMax(session, 0, PRODUCE)).as("and the broker's own decides on broker 0").hasValue(5);
            assertThat(traffic.liveConnectionStillServes(session)).as("a ceiling closes no connection").isTrue();

            session.mutations().execute(ceiling(null, PRODUCE, 1000));
            assertThat(traffic.advertisedMax(session, 1, PRODUCE))
                    .as("a ceiling above the native maximum raises nothing").hasValue(native0);

            session.mutations().execute(ceiling(null, METADATA, 3));
            assertThat(traffic.advertisedMax(session, 1, METADATA)).hasValue(3);
            assertThat(traffic.answersMetadataVersion5(session, 1))
                    .as("it is advertised and never enforced: a natively supported request above it is still answered").isTrue();

            session.mutations().execute(ceiling(0, PRODUCE, null));
            session.mutations().execute(ceiling(null, PRODUCE, null));
            session.mutations().execute(ceiling(null, METADATA, null));
            assertThat(traffic.advertisedMax(session, 0, PRODUCE)).as("removing the ceilings restores the native maximum").hasValue(native0);
            assertThat(traffic.advertisedMax(session, 1, METADATA).orElseThrow()).isGreaterThanOrEqualTo(5);
        }
    }

    /**
     * A handshake fault (an ApiVersions request answered with an error) takes precedence over a ceiling for the request it
     * matches and leaves the ceiling in place: the next ApiVersions advertises it again.
     */
    @Test
    default void aMatchingHandshakeFaultTakesPrecedenceOverACeilingAndLeavesItInPlace() {
        List<CapabilityId> faults = createBackend().capabilities().supported().stream()
                .filter(id -> HANDSHAKE_FAULT.matcher(id.value()).matches()).toList();
        Assumptions.assumeFalse(faults.isEmpty(), "no handshake fault is advertised");
        Assumptions.assumeTrue(createBackend().capabilities().supports(SET_CEILING), "no API version ceiling is advertised");
        requireArming();
        ApiVersionsTraffic traffic = requireTraffic2();
        for (CapabilityId fault : faults) {
            java.util.regex.Matcher m = HANDSHAKE_FAULT.matcher(fault.value());
            assertThat(m.matches()).isTrue();
            int code = Integer.parseInt(m.group(1));
            try (ClusterSession session = createBackend().start(twoBrokers())) {
                session.mutations().execute(ceiling(null, PRODUCE, 5));
                session.faults().arm(new studio.goodlabs.kafka.kestrel.domain.fault.FaultRule(
                        new studio.goodlabs.kafka.kestrel.domain.fault.RuleId("handshake-" + code),
                        new studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector(
                                KafkaApiKey.of(18), Optional.empty(), Optional.empty(), Optional.empty(),
                                new studio.goodlabs.kafka.kestrel.domain.fault.Occurrence(
                                        1, studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope.CLUSTER)),
                        studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY,
                        new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError(
                                studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(code))));

                assertThat(traffic.apiVersionsErrorCode(session, 0))
                        .as("%s: the first ApiVersions is answered with the error: the fault takes precedence over the ceiling", fault)
                        .isEqualTo(code);
                assertThat(traffic.advertisedMax(session, 0, PRODUCE))
                        .as("%s: the rule fired once and the ceiling was never removed", fault).hasValue(5);
            }
        }
    }

    @Test
    default void aCeilingForABrokerTheClusterDoesNotHaveIsAnErrorNeverANoOp() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(SET_CEILING), "no API version ceiling is advertised");
        try (ClusterSession session = createBackend().start(twoBrokers())) {
            assertThatThrownBy(() -> session.mutations().execute(ceiling(97, PRODUCE, 5))).isInstanceOf(BackendError.class);
        }
    }
}
