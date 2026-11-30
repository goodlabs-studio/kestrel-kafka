// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.contract.RequestScopeDouble.BrokerFlaw;
import studio.goodlabs.kafka.kestrel.contract.RequestScopeDouble.ComposeFlaw;
import studio.goodlabs.kafka.kestrel.contract.RequestScopeDouble.MoveFlaw;
import studio.goodlabs.kafka.kestrel.contract.RequestScopeDouble.RawFlaw;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/**
 * Proves, with a flawed double each, that four contracts of the request-scope capabilities (#56) are not vacuous: the broker predicate
 * ({@link BrokerPredicateContract}), the move of one coordinator ({@link CoordinatorMoveContract}), the raw error codes
 * ({@link RawErrorCodeContract}) and the composition of an error with a patch ({@link ResponsePatchContract}). Until now only the Go
 * negative controls (negative-controls.sh) bit them. For each: the flawless double passes the contract test and really RAN it (a
 * skipped test is not a pass), and every deliberate departure makes it FAIL (a skip is not a catch either).
 */
class RequestScopeContractBitesTest {

    private static final int RETENTION = 256;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        for (String id : new String[] {
            "fault.match.api-0.broker", "fault.match.api-1.broker", "fault.match.api-10.broker",
            "fault.before-apply.error.api-0.code-6", "fault.before-apply.error.api-0.code-7",
            "fault.before-apply.error.api-1.code-29", "fault.before-apply.error.api-10.code-15",
            "fault.before-apply.error.api-11.code-30", "fault.before-apply.error.api-1.code-neg1",
            "fault.before-apply.error.api-8.code-neg1",
            "fault.before-apply.error.api-22.code-15", "fault.before-apply.error.api-22.code-31",
            "fault.before-apply.error.api-22.code-51", "fault.before-apply.error.api-22.code-53",
            "fault.before-send.patch.api-0.set-throttle",
            "cluster.mutation.move-group-coordinator", "cluster.mutation.move-transaction-coordinator"}) {
            all.add(new CapabilityId(id));
        }
        return all;
    }

    private static RequestScopeDouble backend(BrokerFlaw b, RawFlaw r, MoveFlaw m, ComposeFlaw c) {
        return new RequestScopeDouble(advertised(), b, r, m, c, 0);
    }

    private static RequestScopeDouble backend(BrokerFlaw b, RawFlaw r, int api) {
        return new RequestScopeDouble(advertised(), b, r, MoveFlaw.NONE, ComposeFlaw.NONE, api);
    }

    /** The flawless double passed and really ran the contract test (a skip is not a pass). */
    private static void assertPassed(ContractRunner.MethodOutcome outcome) {
        assertThat(outcome.verdict()).as("%s", outcome.cause()).isEqualTo(ContractRunner.Verdict.PASSED);
    }

    /** The contract test failed on an assertion of its own: a skip, a watchdog or another exception is no detection. */
    private static void assertDetected(ContractRunner.MethodOutcome outcome, String description) {
        assertThat(outcome.verdict()).as("%s: %s", description, outcome.cause()).isEqualTo(ContractRunner.Verdict.DETECTED);
    }

    // --- the broker predicate ---

    private static ContractRunner.MethodOutcome brokerPredicate(BrokerFlaw flaw, int api) {
        return ContractRunner.runMethod(BrokerPredicateContract.class,
                "aRuleThatNamesABrokerActsOnThatBrokersRequestsAndOnNoOthers", time -> {
            RequestScopeDouble backend = backend(flaw, RawFlaw.NONE, api).onLogicalTime(time);
            return new ContractRunner.Target<>(new BrokerPredicateContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public Optional<LeaderView> leaderView() {
                return Optional.of(backend.leaderView());
            }

            @Override
            public Optional<BrokerTraffic> brokerTraffic() {
                return Optional.of(backend.brokerTraffic());
            }

            @Override
            public studio.goodlabs.kafka.kestrel.application.service.TimeSource observationTimeSource() {
                return time;
            }
        }, backend.inner());
        });
    }

    @Test
    void theBrokerPredicateContractIsPassedByAFlawlessDoubleAndActuallyRuns() {
        assertPassed(brokerPredicate(BrokerFlaw.NONE, 0));
    }

    @ParameterizedTest
    @EnumSource(value = BrokerFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDepartureFromTheBrokerPredicateIsCaught(BrokerFlaw flaw) {
        assertDetected(brokerPredicate(flaw, 0), "a double that " + flaw + " must fail the contract");
    }

    /** Each cell bites alone: a flaw confined to the requests of one API fails the contract for that cell. */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {0, 1, 10})
    void aDepartureOnTheRequestsOfOneApiAloneIsCaughtForThatCell(int api) {
        ContractRunner.MethodOutcome outcome = brokerPredicate(BrokerFlaw.IGNORES_THE_BROKER, api);
        assertDetected(outcome, "a double that ignores the broker for API " + api + " only must fail the contract");
        assertThat(outcome.cause().getMessage()).as("it is the cell of API %d that failed", api).contains("api-" + api + ".broker");
    }

    // --- the move of one coordinator ---

    private static ContractRunner.MethodOutcome move(MoveFlaw flaw, String method) {
        return ContractRunner.runMethod(CoordinatorMoveContract.class, method, time -> {
            RequestScopeDouble backend = backend(BrokerFlaw.NONE, RawFlaw.NONE, flaw, ComposeFlaw.NONE).onLogicalTime(time);
            return new ContractRunner.Target<>(new CoordinatorMoveContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<CoordinatorRehashContract.CoordinatorView> moveCoordinatorView() {
                return Optional.of(backend.coordinatorView());
            }
        }, backend.inner());
        });
    }

    private static final String[] MOVES = {
        "aGroupCoordinatorMovesAloneToTheNextBrokerOrTheOneNamed", "aTransactionCoordinatorMovesAloneToTheNextBrokerOrTheOneNamed"};

    @Test
    void theCoordinatorMoveContractIsPassedByAFlawlessDoubleAndActuallyRuns() {
        for (String method : MOVES) {
            assertPassed(move(MoveFlaw.NONE, method));
        }
    }

    @ParameterizedTest
    @EnumSource(value = MoveFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDepartureFromTheCoordinatorMoveIsCaughtForGroupsAndTransactionsAlike(MoveFlaw flaw) {
        for (String method : MOVES) {
            assertDetected(move(flaw, method), "a double that " + flaw + " must fail " + method);
        }
    }

    // --- the raw error codes ---

    private static ContractRunner.MethodOutcome raw(RawFlaw flaw, int api) {
        return raw(advertised(), flaw, api);
    }

    private static ContractRunner.MethodOutcome raw(Set<CapabilityId> advertised, RawFlaw flaw, int api) {
        return ContractRunner.runMethod(RawErrorCodeContract.class,
                "anErrorAClientDoesNotReportAsWhatItIsIsWrittenExactlyAndNothingWasApplied", time -> {
            RequestScopeDouble backend =
                    new RequestScopeDouble(advertised, BrokerFlaw.NONE, flaw, MoveFlaw.NONE, ComposeFlaw.NONE, api).onLogicalTime(time);
            return new ContractRunner.Target<>(new RawErrorCodeContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public Optional<RawErrorTraffic> rawErrorTraffic() {
                return Optional.of(backend.rawErrorTraffic());
            }

            @Override
            public studio.goodlabs.kafka.kestrel.application.service.TimeSource observationTimeSource() {
                return time;
            }
        }, backend.inner());
        });
    }

    @Test
    void theRawErrorCodeContractIsPassedByAFlawlessDoubleAndActuallyRuns() {
        assertPassed(raw(RawFlaw.NONE, 0));
    }

    @ParameterizedTest
    @EnumSource(value = RawFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDepartureFromTheRawErrorCodesIsCaught(RawFlaw flaw) {
        assertDetected(raw(flaw, 0), "a double that " + flaw + " must fail the contract");
    }

    /** Each cell bites alone: a departure confined to one API (11 JoinGroup code 30, 8 OffsetCommit and 1 Fetch code -1) fails that cell. */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "ANSWER_CODE_LOST,1", "ANSWER_CODE_LOST,8", "ANSWER_CODE_LOST,11", "ANSWER_CODE_LOST,22",
        "MINUS_ONE_ANSWERED_AS_ANOTHER_CODE,1", "MINUS_ONE_ANSWERED_AS_ANOTHER_CODE,8",
        "REQUEST_STILL_APPLIED,8", "REQUEST_STILL_APPLIED,11",
        "FIRES_EVERY_TIME,1", "FIRES_EVERY_TIME,8", "FIRES_EVERY_TIME,11", "FIRES_EVERY_TIME,22",
        "NOT_RECORDED,1", "NOT_RECORDED,8", "NOT_RECORDED,11", "NOT_RECORDED,22",
        "WRONG_PHASE,1", "WRONG_PHASE,8", "WRONG_PHASE,11", "WRONG_PHASE,22"})
    void aDepartureOnOneRawCellAloneIsCaughtForThatCell(RawFlaw flaw, int api) {
        ContractRunner.MethodOutcome outcome = raw(flaw, api);
        assertDetected(outcome, "a double that " + flaw + " on API " + api + " only must fail the contract");
        assertThat(String.valueOf(outcome.cause().getMessage())).as("it is the cell of API %d that failed", api).contains("api-" + api + ".code-");
    }

    /**
     * The raw error code contract is the authoritative verifier of every InitProducerId error cell (#282): a cell outside the codes the
     * suite knows (42 here) is claimed by it, so a backend that advertises one and does not answer it as asked fails for that cell, on
     * the code the answer carries, and one that answers it as asked passes. It never vanishes through a filter.
     */
    @Test
    void anAdvertisedInitProducerIdErrorOutsideTheKnownCodesIsVerifiedAndFailsWhenItIsNotAnsweredAsAsked() {
        CapabilityId unknown = new CapabilityId("fault.before-apply.error.api-22.code-42");
        assertThat(ContractRegistry.contractFor(unknown)).as("the protocol contract claims it").contains(RawErrorCodeContract.class);
        Set<CapabilityId> only = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        only.add(unknown);

        assertPassed(raw(only, RawFlaw.NONE, 22));
        ContractRunner.MethodOutcome lost = raw(only, RawFlaw.ANSWER_CODE_LOST, 22);
        assertDetected(lost, "a backend that does not answer code 42 as asked fails");
        assertThat(String.valueOf(lost.cause().getMessage())).as("it is the cell of code 42 that failed, on the code the answer carries")
                .contains("api-22.code-42").contains("the code the answer carries");
    }
    // --- the composition of an error with a patch ---

    private static ContractRunner.MethodOutcome compose(ComposeFlaw flaw) {
        return ContractRunner.runMethod(ResponsePatchContract.class,
                "anErrorAnswerAndAResponsePatchComposeAndEveryOtherOverlapIsTheEarliestArmedAlone", time -> {
            RequestScopeDouble backend = backend(BrokerFlaw.NONE, RawFlaw.NONE, MoveFlaw.NONE, flaw).onLogicalTime(time);
            return new ContractRunner.Target<>(new ResponsePatchContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public boolean composesErrorAndPatch() {
                return true;
            }

            @Override
            public Optional<PatchTraffic> patchTraffic() {
                return Optional.of(backend.patchTraffic());
            }

            @Override
            public studio.goodlabs.kafka.kestrel.application.service.TimeSource observationTimeSource() {
                return time;
            }
        }, backend.inner());
        });
    }

    @Test
    void theCompositionContractIsPassedByAFlawlessDoubleAndActuallyRuns() {
        assertPassed(compose(ComposeFlaw.NONE));
    }

    @ParameterizedTest
    @EnumSource(value = ComposeFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDepartureFromTheCompositionIsCaught(ComposeFlaw flaw) {
        assertDetected(compose(flaw), "a double that " + flaw + " must fail the contract");
    }
}
