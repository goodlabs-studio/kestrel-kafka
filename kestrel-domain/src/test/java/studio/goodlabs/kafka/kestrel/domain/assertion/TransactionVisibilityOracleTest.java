// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The transaction visibility oracle (D7-16): offsets and counts only. While a transaction is open the last stable offset is
 * behind the high watermark; once it has ended the two meet; neither ever goes backwards between two witnesses a frontier
 * orders. It claims nothing about a record, and it cannot decide on a witness that does not state a last stable offset.
 */
class TransactionVisibilityOracleTest {

    private static final TopicPartition T0 = new TopicPartition("t", 0);

    private static StateSnapshot offsets(long hwm, OptionalLong lso, OptionalLong frontier) {
        return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(T0)),
                new StateAnswer.Present(new StateValue.PartitionOffsetsValue(
                        Map.of(T0, new StateValue.PartitionOffset(0, hwm, lso)))),
                frontier, frontier.isPresent() ? ConsistencyGuarantee.AT_LEAST_FRONTIER : ConsistencyGuarantee.UNORDERED, "test");
    }

    private static AssertionResult run(Map<String, StateSnapshot> witnesses) {
        return new TransactionVisibilityOracle("during", "after", T0).evaluate(new Evidence(List.of(), witnesses, Optional.empty()));
    }

    @Test
    void anOpenTransactionHoldsTheLastStableOffsetBehindTheHighWatermarkAndEndingItClosesTheGap() {
        AssertionResult result = run(Map.of(
                "during", offsets(5, OptionalLong.of(2), OptionalLong.of(10)),
                "after", offsets(6, OptionalLong.of(6), OptionalLong.of(20))));

        assertThat(result.passed()).isTrue();
    }

    @Test
    void aLastStableOffsetThatWasNotBehindTheHighWatermarkWhileOpenIsDisproved() {
        AssertionResult result = run(Map.of(
                "during", offsets(5, OptionalLong.of(5), OptionalLong.of(10)),
                "after", offsets(6, OptionalLong.of(6), OptionalLong.of(20))));

        assertThat(result.passed()).isFalse();
        assertThat(result.detail()).contains("during").contains("not behind");
    }

    @Test
    void aGapThatStaysOpenAfterTheTransactionEndedIsDisproved() {
        AssertionResult result = run(Map.of(
                "during", offsets(5, OptionalLong.of(2), OptionalLong.of(10)),
                "after", offsets(6, OptionalLong.of(2), OptionalLong.of(20))));

        assertThat(result.passed()).isFalse();
        assertThat(result.detail()).contains("after").contains("did not meet");
    }

    @Test
    void offsetsThatWentBackwardsBetweenTheWitnessesAreDisproved() {
        AssertionResult result = run(Map.of(
                "during", offsets(5, OptionalLong.of(3), OptionalLong.of(10)),
                "after", offsets(4, OptionalLong.of(4), OptionalLong.of(20))));

        assertThat(result.passed()).isFalse();
        assertThat(result.detail()).contains("high watermark");
    }

    @Test
    void aWitnessWithoutALastStableOffsetOrWithoutAFrontierOrOutOfOrderCannotBeJudged() {
        assertThatThrownBy(() -> run(Map.of(
                "during", offsets(5, OptionalLong.empty(), OptionalLong.of(10)),
                "after", offsets(6, OptionalLong.of(6), OptionalLong.of(20)))))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("last stable offset");
        assertThatThrownBy(() -> run(Map.of(
                "during", offsets(5, OptionalLong.of(2), OptionalLong.empty()),
                "after", offsets(6, OptionalLong.of(6), OptionalLong.of(20)))))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("frontier");
        assertThatThrownBy(() -> run(Map.of(
                "during", offsets(5, OptionalLong.of(2), OptionalLong.of(30)),
                "after", offsets(6, OptionalLong.of(6), OptionalLong.of(20)))))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("before");
    }

    @Test
    void itNeedsTheTwoWitnessesOrderedAndTheLastStableOffsetFieldAndSaysSoBeforeAnythingRuns() {
        TransactionVisibilityOracle oracle = new TransactionVisibilityOracle("during", "after", T0);

        assertThat(oracle.witnesses()).extracting(EvidenceAssertion.WitnessRequirement::name).containsExactly("during", "after");
        assertThat(oracle.witnesses()).extracting(EvidenceAssertion.WitnessRequirement::minimum)
                .containsOnly(ConsistencyGuarantee.AT_LEAST_FRONTIER);
        assertThat(oracle.requires()).extracting(r -> r.id().value())
                .contains("state.read.partition-offsets", "state.guarantee.at-least-frontier", "state.field.partition-offsets.last-stable-offset");
    }
}
