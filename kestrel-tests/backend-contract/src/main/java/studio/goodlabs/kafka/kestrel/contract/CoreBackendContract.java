// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import java.util.Set;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * The mandatory contract: every backend must pass this, whatever else it can do. It covers
 * session lifecycle and isolation, capability reporting, and the rule that an optional port
 * the session does not support must reject operations rather than ignore them.
 */
public interface CoreBackendContract extends BackendContractFixture {

    /** A capability id no backend advertises. */
    CapabilityId UNADVERTISED = new CapabilityId("kestrel.contract.never-advertised");

    /** A backend states its implementation version or states that it is unknown; it never reports a blank one or answers null. */
    @Test
    default void implementationVersionIsKnownOrExplicitlyUnknown() {
        var version = createBackend().implementationVersion();

        assertThat(version).isNotNull();
        version.ifPresent(text -> assertThat(text).isNotBlank());
    }

    @Test
    default void sessionHasIdentityAndBootstrapEndpoints() {
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            assertThat(session.id()).isNotNull();
            assertThat(session.bootstrapEndpoints().addresses()).isNotEmpty();
        }
    }

    @Test
    default void closeIsIdempotent() {
        ClusterSession session = createBackend().start(sampleSpec());

        session.close();

        assertThatCode(session::close).doesNotThrowAnyException();
    }

    @Test
    default void sessionsAreIsolated() {
        ClusterBackend backend = createBackend();
        try (ClusterSession first = backend.start(sampleSpec());
                ClusterSession second = backend.start(sampleSpec())) {
            assertThat(first.id()).isNotEqualTo(second.id());
            assertThat(first.bootstrapEndpoints()).isNotEqualTo(second.bootstrapEndpoints());
        }
    }

    @Test
    default void closingOneSessionDoesNotAffectAnother() {
        ClusterBackend backend = createBackend();
        try (ClusterSession survivor = backend.start(sampleSpec())) {
            ClusterSession closed = backend.start(sampleSpec());
            closed.close();

            assertThat(survivor.bootstrapEndpoints().addresses()).isNotEmpty();
        }
    }

    @Test
    default void runtimeCapabilitiesAreWithinWhatTheBackendAdvertises() {
        ClusterBackend backend = createBackend();
        try (ClusterSession session = backend.start(sampleSpec())) {
            assertThat(session.runtimeCapabilities().isSubsetOf(backend.capabilities()))
                    .as("a session must not claim more than its backend advertises")
                    .isTrue();
        }
    }

    @Test
    default void preflightWithNoRequirementsIsSupported() {
        assertThat(createBackend().preflight(sampleSpec(), Set.of())).isInstanceOf(PreflightResult.Supported.class);
    }

    @Test
    default void preflightNamesExactlyTheMissingCapabilities() {
        PreflightResult result =
                createBackend().preflight(sampleSpec(), Set.of(new CapabilityRequirement(UNADVERTISED)));

        assertThat(result).isInstanceOfSatisfying(PreflightResult.Unsupported.class, unsupported ->
                assertThat(unsupported.missing()).containsExactly(UNADVERTISED));
    }

    @Test
    default void preflightNeverPromisesWhatTheBackendDoesNotAdvertise() {
        ClusterBackend backend = createBackend();
        for (CapabilityId capability : Set.of(
                CoreCapabilities.FAULT_ARMING,
                CoreCapabilities.CLUSTER_MUTATION,
                CoreCapabilities.OBSERVATION,
                CoreCapabilities.STATE_INSPECTION)) {
            if (backend.capabilities().supports(capability)) {
                continue;
            }
            assertThat(backend.preflight(sampleSpec(), Set.of(new CapabilityRequirement(capability))))
                    .as("preflight for unadvertised %s", capability)
                    .isInstanceOf(PreflightResult.Unsupported.class);
        }
    }

    @Test
    default void unsupportedPortsRejectOperationsInsteadOfIgnoringThem() {
        ClusterBackend backend = createBackend();
        try (ClusterSession session = backend.start(sampleSpec())) {
            if (!session.runtimeCapabilities().supports(CoreCapabilities.FAULT_ARMING)) {
                assertThatThrownBy(() -> session.faults().arm(ContractSamples.faultRule("rule-1")))
                        .isInstanceOf(BackendError.CapabilityMissing.class);
            }
            if (!session.runtimeCapabilities().supports(CoreCapabilities.CLUSTER_MUTATION)) {
                assertThatThrownBy(() -> session.mutations().execute(ContractSamples.mutation()))
                        .isInstanceOf(BackendError.CapabilityMissing.class);
            }
            if (!session.runtimeCapabilities().supports(CoreCapabilities.OBSERVATION)) {
                assertThatThrownBy(() -> session.observations().events(ReplayPosition.live()))
                        .isInstanceOf(BackendError.CapabilityMissing.class);
            }
            if (!session.runtimeCapabilities().supports(CoreCapabilities.STATE_INSPECTION)) {
                assertThatThrownBy(() -> session.state().snapshot(ContractSamples.stateQuery()))
                        .isInstanceOf(BackendError.CapabilityMissing.class);
            }
        }
    }

    @Test
    default void anUnadvertisedObservationPortRejectsTheSubscriptionInsteadOfIgnoringIt() {
        ClusterBackend backend = createBackend();
        Assumptions.assumeFalse(backend.capabilities().supports(CoreCapabilities.OBSERVATION));

        try (ClusterSession session = backend.start(sampleSpec())) {
            assertThatThrownBy(() -> session.observations().events(ReplayPosition.live()))
                    .isInstanceOf(BackendError.CapabilityMissing.class);
        }
    }
}
