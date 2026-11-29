// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opentest4j.TestAbortedException;

/**
 * Proves the observation contracts are not vacuous: a backend with exactly one deliberate flaw
 * fails at least one contract test, and the flawless one fails none. The contract methods are run
 * directly, so a failure here is a real assertion failure of the contract.
 */
class ObservationContractBitesTest {

    private static final int RETENTION = 8;

    /** Every contract a backend advertising all of observation must pass, bound to one backend. */
    private abstract static class AllContracts implements CoreBackendContract, FaultArmingContract, ObservationContract,
            RuleArmedEventContract, RequestObservedEventContract, RuleMatchedEventContract, FaultAppliedEventContract,
            ResponseWrittenEventContract, ConnectionClosedEventContract, ProducerIdentityContract, FetchSessionContract,
            GroupMemberContract, ResponseErrorsContract, FrameBytesContract, ConnectionIdentityContract,
            CoordinatorKeysContract, RequestGroupsContract, RequestTopicsContract, ProduceAcksContract,
            ProduceCompressionContract, EndTxnCommitContract {}

    private static AllContracts contractsFor(ObservingBackend.Flaw flaw) {
        ObservingBackend backend = new ObservingBackend(ObservingBackend.ALL_OBSERVATION, RETENTION, flaw);
        return new AllContracts() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public Optional<ObservationTraffic> observationTraffic() {
                return Optional.of(backend.traffic());
            }

            @Override
            public Duration observationTimeout() {
                return Duration.ofMillis(400);
            }
        };
    }

    /** The names of the contract tests that fail (not skip) for the backend. */
    private static List<String> failures(ObservingBackend.Flaw flaw) throws IllegalAccessException {
        AllContracts contracts = contractsFor(flaw);
        List<String> failed = new ArrayList<>();
        for (Class<?> contract : AllContracts.class.getInterfaces()) {
            for (Method method : contract.getDeclaredMethods()) {
                if (!method.isAnnotationPresent(Test.class)) {
                    continue;
                }
                try {
                    method.invoke(contracts);
                } catch (InvocationTargetException e) {
                    if (!(e.getCause() instanceof TestAbortedException)) {
                        failed.add(contract.getSimpleName() + "." + method.getName());
                    }
                }
            }
        }
        return failed;
    }

    @Test
    void aFlawlessBackendFailsNoContractTest() throws Exception {
        assertThat(failures(ObservingBackend.Flaw.NONE)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(
            value = ObservingBackend.Flaw.class,
            names = {"NONE", "CONNECTION_NAMED_WITHOUT_CAPABILITY", "ACKS_NAMED_WITHOUT_CAPABILITY"}, // the latter needs a backend that does not advertise: see its own test
            mode = EnumSource.Mode.EXCLUDE)
    void eachDeliberateFlawIsCaughtByAContractTest(ObservingBackend.Flaw flaw) throws Exception {
        assertThat(failures(flaw)).as("contract tests that fail for %s", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatNamesAConnectionItDoesNotAdvertiseIsCaughtByTheAbsenceContract() {
        ObservingBackend leaky = new ObservingBackend(
                java.util.Set.of(
                        studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.OBSERVATION,
                        studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities.REQUEST_OBSERVED),
                RETENTION,
                ObservingBackend.Flaw.CONNECTION_NAMED_WITHOUT_CAPABILITY);
        ConnectionIdentityContract contract = new ConnectionIdentityContract() {
            @Override
            public ClusterBackend createBackend() {
                return leaky;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public Optional<ObservationTraffic> observationTraffic() {
                return Optional.of(leaky.traffic());
            }

            @Override
            public Duration observationTimeout() {
                return Duration.ofMillis(400);
            }
        };

        org.junit.jupiter.api.Assertions.assertThrows(
                AssertionError.class, contract::whereRequestsDoNotAdvertiseConnectionIdentityNoRequestNamesOne);
    }

    @Test
    void aBackendThatReportsAnAcknowledgmentModeItDoesNotAdvertiseIsCaughtByTheAbsenceContract() {
        ObservingBackend leaky = new ObservingBackend(
                java.util.Set.of(
                        studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.OBSERVATION,
                        studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities.REQUEST_OBSERVED),
                RETENTION,
                ObservingBackend.Flaw.ACKS_NAMED_WITHOUT_CAPABILITY);
        ProduceAcksContract contract = new ProduceAcksContract() {
            @Override
            public ClusterBackend createBackend() {
                return leaky;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public Optional<ObservationTraffic> observationTraffic() {
                return Optional.of(leaky.traffic());
            }

            @Override
            public Duration observationTimeout() {
                return Duration.ofMillis(400);
            }
        };

        org.junit.jupiter.api.Assertions.assertThrows(
                AssertionError.class, contract::whereProduceAcksAreNotAdvertisedNoRequestReportsOne);
    }

    @Test
    void aFailureOfTheGroupContractSaysWhatTheTraceHeld() throws Exception {
        AllContracts contracts = contractsFor(ObservingBackend.Flaw.GROUP_MEMBER_ID_EMPTY);

        Method method = GroupMemberContract.class.getDeclaredMethod(
                "aStaticMemberCarriesItsGroupItsInstanceItsAssignedMemberIdAndGeneration");
        InvocationTargetException failure = org.junit.jupiter.api.Assertions.assertThrows(
                InvocationTargetException.class, () -> method.invoke(contracts));

        assertThat(failure.getCause()).isInstanceOf(AssertionError.class);
        assertThat(failure.getCause().getMessage())
                .contains("what the trace held", "api=11", "api=14", "instance=contract-instance-1")
                .contains("stream completed:", "subscription error: none");
    }

    @Test
    void theFlawsAreCaughtByTheContractThatStatesTheirRule() throws Exception {
        assertThat(failures(ObservingBackend.Flaw.NO_CURSOR)).anyMatch(n -> n.startsWith("ObservationContract."));
        assertThat(failures(ObservingBackend.Flaw.STARTS_AT_OLDEST))
                .contains("ObservationContract.anEvictedPositionFailsAtOnceAndNeverStartsFromTheOldestRetained");
        assertThat(failures(ObservingBackend.Flaw.SKIPS_AHEAD))
                .contains("ObservationContract.aSubscriberThatFallsBehindFailsAtTheEvictedEventAndIsNeverHandedALaterOne");
        assertThat(failures(ObservingBackend.Flaw.LOSS_POISONS_ALL))
                .contains("ObservationContract.aLossFailsOnlyTheAffectedSubscriptionNotOneThatKeptUp");
        assertThat(failures(ObservingBackend.Flaw.CLOSE_COMPLETES_OVER_GAP))
                .contains("ObservationContract.aNormalCompletionNeverConcealsAGap");
        assertThat(failures(ObservingBackend.Flaw.CLOSE_DROPS_RETAINED))
                .contains("ObservationContract.closingTheSessionDrainsWhatIsStillRetainedThenCompletes");
        assertThat(failures(ObservingBackend.Flaw.OMITS_RESPONSE_WRITTEN))
                .contains("ResponseWrittenEventContract.anOrdinaryResponseIsRecordedForItsRequestAfterItsCause");
        assertThat(failures(ObservingBackend.Flaw.FAULT_CLOSE_WITHOUT_CAUSE))
                .contains("ConnectionClosedEventContract.aConnectionClosedByAFaultNamesTheFaultThatClosedIt");
        assertThat(Stream.of(ObservingBackend.Flaw.values()).count()).isGreaterThan(10);
    }
}
