// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opentest4j.TestAbortedException;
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

    private enum Outcome { PASSED, FAILED, SKIPPED }

    /** Why the last contract test failed, for the message of an assertion about a flawless double. */
    private static volatile Throwable lastCause;

    private static Outcome run(Object contract, Class<?> contractType, String method) throws Exception {
        Method test = contractType.getDeclaredMethod(method);
        try {
            test.invoke(contract);
            return Outcome.PASSED;
        } catch (InvocationTargetException e) {
            lastCause = e.getCause();
            return e.getCause() instanceof TestAbortedException ? Outcome.SKIPPED : Outcome.FAILED;
        }
    }

    // --- the broker predicate ---

    private static Outcome brokerPredicate(BrokerFlaw flaw, int api) throws Exception {
        RequestScopeDouble backend = backend(flaw, RawFlaw.NONE, api);
        BrokerPredicateContract contract = new BrokerPredicateContract() {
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
        };
        return run(contract, BrokerPredicateContract.class, "aRuleThatNamesABrokerActsOnThatBrokersRequestsAndOnNoOthers");
    }

    @Test
    void theBrokerPredicateContractIsPassedByAFlawlessDoubleAndActuallyRuns() throws Exception {
        assertThat(brokerPredicate(BrokerFlaw.NONE, 0)).as("%s", lastCause).isEqualTo(Outcome.PASSED);
    }

    @ParameterizedTest
    @EnumSource(value = BrokerFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDepartureFromTheBrokerPredicateIsCaught(BrokerFlaw flaw) throws Exception {
        assertThat(brokerPredicate(flaw, 0)).as("a double that %s must fail the contract", flaw).isEqualTo(Outcome.FAILED);
    }

    /** Each cell bites alone: a flaw confined to the requests of one API fails the contract for that cell. */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {0, 1, 10})
    void aDepartureOnTheRequestsOfOneApiAloneIsCaughtForThatCell(int api) throws Exception {
        assertThat(brokerPredicate(BrokerFlaw.IGNORES_THE_BROKER, api))
                .as("a double that ignores the broker for API %d only must fail the contract", api).isEqualTo(Outcome.FAILED);
        assertThat(lastCause.getMessage()).as("it is the cell of API %d that failed", api).contains("api-" + api + ".broker");
    }

    // --- the move of one coordinator ---

    private static Outcome move(MoveFlaw flaw, String method) throws Exception {
        RequestScopeDouble backend = backend(BrokerFlaw.NONE, RawFlaw.NONE, flaw, ComposeFlaw.NONE);
        CoordinatorMoveContract contract = new CoordinatorMoveContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<CoordinatorRehashContract.CoordinatorView> moveCoordinatorView() {
                return Optional.of(backend.coordinatorView());
            }
        };
        return run(contract, CoordinatorMoveContract.class, method);
    }

    private static final String[] MOVES = {
        "aGroupCoordinatorMovesAloneToTheNextBrokerOrTheOneNamed", "aTransactionCoordinatorMovesAloneToTheNextBrokerOrTheOneNamed"};

    @Test
    void theCoordinatorMoveContractIsPassedByAFlawlessDoubleAndActuallyRuns() throws Exception {
        for (String method : MOVES) {
            assertThat(move(MoveFlaw.NONE, method)).as("%s: %s", method, lastCause).isEqualTo(Outcome.PASSED);
        }
    }

    @ParameterizedTest
    @EnumSource(value = MoveFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDepartureFromTheCoordinatorMoveIsCaughtForGroupsAndTransactionsAlike(MoveFlaw flaw) throws Exception {
        for (String method : MOVES) {
            assertThat(move(flaw, method)).as("a double that %s must fail %s", flaw, method).isEqualTo(Outcome.FAILED);
        }
    }

    // --- the raw error codes ---

    private static Outcome raw(RawFlaw flaw, int api) throws Exception {
        return raw(advertised(), flaw, api);
    }

    private static Outcome raw(Set<CapabilityId> advertised, RawFlaw flaw, int api) throws Exception {
        RequestScopeDouble backend = new RequestScopeDouble(advertised, BrokerFlaw.NONE, flaw, MoveFlaw.NONE, ComposeFlaw.NONE, api);
        RawErrorCodeContract contract = new RawErrorCodeContract() {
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
        };
        return run(contract, RawErrorCodeContract.class, "anErrorAClientDoesNotReportAsWhatItIsIsWrittenExactlyAndNothingWasApplied");
    }

    @Test
    void theRawErrorCodeContractIsPassedByAFlawlessDoubleAndActuallyRuns() throws Exception {
        assertThat(raw(RawFlaw.NONE, 0)).as("%s", lastCause).isEqualTo(Outcome.PASSED);
    }

    @ParameterizedTest
    @EnumSource(value = RawFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDepartureFromTheRawErrorCodesIsCaught(RawFlaw flaw) throws Exception {
        assertThat(raw(flaw, 0)).as("a double that %s must fail the contract", flaw).isEqualTo(Outcome.FAILED);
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
    void aDepartureOnOneRawCellAloneIsCaughtForThatCell(RawFlaw flaw, int api) throws Exception {
        assertThat(raw(flaw, api)).as("a double that %s on API %d only must fail the contract", flaw, api).isEqualTo(Outcome.FAILED);
        assertThat(String.valueOf(lastCause.getMessage())).as("it is the cell of API %d that failed", api).contains("api-" + api + ".code-");
    }

    /**
     * The raw error code contract is the authoritative verifier of every InitProducerId error cell (#282): a cell outside the codes the
     * suite knows (42 here) is claimed by it, so a backend that advertises one and does not answer it as asked fails for that cell, on
     * the code the answer carries, and one that answers it as asked passes. It never vanishes through a filter.
     */
    @Test
    void anAdvertisedInitProducerIdErrorOutsideTheKnownCodesIsVerifiedAndFailsWhenItIsNotAnsweredAsAsked() throws Exception {
        CapabilityId unknown = new CapabilityId("fault.before-apply.error.api-22.code-42");
        assertThat(ContractRegistry.contractFor(unknown)).as("the protocol contract claims it").contains(RawErrorCodeContract.class);
        Set<CapabilityId> only = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        only.add(unknown);

        assertThat(raw(only, RawFlaw.NONE, 22)).as("an honest backend of code 42 passes: %s", lastCause).isEqualTo(Outcome.PASSED);
        assertThat(raw(only, RawFlaw.ANSWER_CODE_LOST, 22)).as("a backend that does not answer code 42 as asked fails").isEqualTo(Outcome.FAILED);
        assertThat(String.valueOf(lastCause.getMessage())).as("it is the cell of code 42 that failed, on the code the answer carries")
                .contains("api-22.code-42").contains("the code the answer carries");
    }
    // --- the composition of an error with a patch ---

    private static Outcome compose(ComposeFlaw flaw) throws Exception {
        RequestScopeDouble backend = backend(BrokerFlaw.NONE, RawFlaw.NONE, MoveFlaw.NONE, flaw);
        ResponsePatchContract contract = new ResponsePatchContract() {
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
        };
        return run(contract, ResponsePatchContract.class, "anErrorAnswerAndAResponsePatchComposeAndEveryOtherOverlapIsTheEarliestArmedAlone");
    }

    @Test
    void theCompositionContractIsPassedByAFlawlessDoubleAndActuallyRuns() throws Exception {
        assertThat(compose(ComposeFlaw.NONE)).as("%s", lastCause).isEqualTo(Outcome.PASSED);
    }

    @ParameterizedTest
    @EnumSource(value = ComposeFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDepartureFromTheCompositionIsCaught(ComposeFlaw flaw) throws Exception {
        assertThat(compose(flaw)).as("a double that %s must fail the contract", flaw).isEqualTo(Outcome.FAILED);
    }
}
