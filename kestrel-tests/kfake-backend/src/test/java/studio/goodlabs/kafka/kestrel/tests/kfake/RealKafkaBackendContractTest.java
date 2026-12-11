// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaBackendProvider;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaSessions;
import studio.goodlabs.kafka.kestrel.contract.ConnectionClosedEventContract;
import studio.goodlabs.kafka.kestrel.contract.ConnectionIdentityContract;
import studio.goodlabs.kafka.kestrel.contract.CoreBackendContract;
import studio.goodlabs.kafka.kestrel.contract.FaultAppliedEventContract;
import studio.goodlabs.kafka.kestrel.contract.FaultArmingContract;
import studio.goodlabs.kafka.kestrel.contract.FaultExecutionContract;
import studio.goodlabs.kafka.kestrel.contract.FrameBytesContract;
import studio.goodlabs.kafka.kestrel.contract.HoldContract;
import studio.goodlabs.kafka.kestrel.contract.HoldTraffic;
import studio.goodlabs.kafka.kestrel.contract.HonestyContract;
import studio.goodlabs.kafka.kestrel.contract.ObservationContract;
import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic;
import studio.goodlabs.kafka.kestrel.contract.ProduceAcksContract;
import studio.goodlabs.kafka.kestrel.contract.ProducerIdentityContract;
import studio.goodlabs.kafka.kestrel.contract.RequestObservedEventContract;
import studio.goodlabs.kafka.kestrel.contract.ResponseWrittenEventContract;
import studio.goodlabs.kafka.kestrel.contract.RuleArmedEventContract;
import studio.goodlabs.kafka.kestrel.contract.StateTraffic;
import studio.goodlabs.kafka.kestrel.contract.RuleArmingContract;
import studio.goodlabs.kafka.kestrel.contract.RuleMatchedEventContract;
import studio.goodlabs.kafka.kestrel.contract.StateWitnessContract;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.conformance.RealKafkaFixture;

/**
 * The real Kafka backend (#299, ADR-0021) against the contracts of what it advertises, on a real Apache Kafka broker in a
 * container, driven by an unmodified Apache Kafka client through the interposer. It implements exactly the contracts for
 * its advertised capabilities, and {@link RealKafkaBackendHonestyTest} checks, without Docker, that this stays true.
 *
 * <p>Opt-in, like the differential: it needs a Docker daemon and fails, never skips, without one.
 */
@Tag("real-kafka")
class RealKafkaBackendContractTest
        implements CoreBackendContract,
                HonestyContract,
                FaultArmingContract,
                FaultExecutionContract,
                HoldContract,
                ObservationContract,
                RuleArmedEventContract,
                RequestObservedEventContract,
                RuleMatchedEventContract,
                RuleArmingContract,
                FaultAppliedEventContract,
                ResponseWrittenEventContract,
                ConnectionClosedEventContract,
                ProducerIdentityContract,
                ProduceAcksContract,
                FrameBytesContract,
                ConnectionIdentityContract,
                StateWitnessContract {

    /** The observation contracts evict events to prove strict replay, so the retention is small. */
    private static final int RETENTION = 64;

    private final Map<String, ClusterSession> sessions = new ConcurrentHashMap<>();
    private KafkaTraffic traffic;

    @AfterEach
    void closeTraffic() {
        if (traffic != null) {
            traffic.close();
        }
    }

    @Override
    public ClusterBackend createBackend() {
        ClusterBackend backend = new RealKafkaBackendProvider().create(RealKafkaFixture.managedOptions(Map.of("event-retention", String.valueOf(RETENTION))));
        // Every session the contracts start is remembered, so the traffic can ask it for the last event it recorded.
        return new ClusterBackend() {
        /** A test double or stub states no implementation version: unknown, explicitly. */
        @Override public java.util.Optional<String> implementationVersion() { return java.util.Optional.empty(); }

            @Override
            public studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities capabilities() {
                return backend.capabilities();
            }

            @Override
            public PreflightResult preflight(
                    ClusterSpecification spec, java.util.Set<CapabilityRequirement> required) {
                return backend.preflight(spec, required);
            }

            @Override
            public ClusterSession start(ClusterSpecification spec) {
                ClusterSession session = backend.start(spec);
                sessions.put(session.id().value(), session);
                return session;
            }
        };
    }

    private KafkaTraffic traffic() {
        if (traffic == null) {
            traffic = new KafkaTraffic(id -> RealKafkaSessions.lastRecordedSequence(sessions.get(id)));
        }
        return traffic;
    }

    @Override
    public int observationRetention() {
        return RETENTION;
    }

    @Override
    public Optional<StateTraffic> stateTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<ObservationTraffic> observationTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<HoldTraffic> holdTraffic() {
        return Optional.of(traffic());
    }
}
