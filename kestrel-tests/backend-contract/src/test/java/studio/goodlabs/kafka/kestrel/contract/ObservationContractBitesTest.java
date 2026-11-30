// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.service.TimeSource;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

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

    /** The double on real time, for the tests that run a contract method directly. */
    private static AllContracts contractsFor(ObservingBackend.Flaw flaw) {
        ObservingBackend backend = new ObservingBackend(ObservingBackend.ALL_OBSERVATION, RETENTION, flaw);
        return contractsOn(backend, null);
    }

    private static AllContracts contractsOn(ObservingBackend backend, ManualTimeSource time) {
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

            @Override
            public TimeSource observationTimeSource() {
                return time != null ? time : TimeSource.system();
            }
        };
    }

    /**
     * The contract tests that fail (not skip) for the backend, as {@code Contract.method}, each run against a double of its own on
     * a clock the run controls (so a flaw that records nothing is detected at the logical deadline of the wait, not after 400 ms
     * of real time). They must be the ones meant to ({@code flaw-expectations/ObservationContract.properties}).
     */
    /** The contracts a double that advertises all of observation must pass together. */
    static List<Class<?>> contractsRun() {
        return List.<Class<?>>of(AllContracts.class.getInterfaces());
    }

    private static java.util.Set<String> failures(ObservingBackend.Flaw flaw) {
        return ContractRunner.run("flaw." + flaw, ObservationContract.class, contractsRun(),
                        (ManualTimeSource time) -> {
                            ObservingBackend backend = new ObservingBackend(ObservingBackend.ALL_OBSERVATION, RETENTION, flaw)
                                    .withVirtualTime(time)
                                    .withLogicalObservationDeadlines();
                            return new ContractRunner.Target<>(contractsOn(backend, time), backend);
                        })
                .requireDetectedAsExpected().detectedBy();
    }

    @Test
    void aFlawlessBackendFailsNoContractTest() {
        assertThat(failures(ObservingBackend.Flaw.NONE)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(
            value = ObservingBackend.Flaw.class,
            names = {"NONE", "CONNECTION_NAMED_WITHOUT_CAPABILITY", "ACKS_NAMED_WITHOUT_CAPABILITY"}, // the latter needs a backend that does not advertise: see its own test
            mode = EnumSource.Mode.EXCLUDE)
    void eachDeliberateFlawIsCaughtByAContractTest(ObservingBackend.Flaw flaw) {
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
    void theFlawsAreCaughtByTheContractThatStatesTheirRule() {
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
