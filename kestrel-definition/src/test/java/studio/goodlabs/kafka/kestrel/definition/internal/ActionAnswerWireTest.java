// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** The answers that state what an await, a quiet interval, a staged offset, a feature, a timed Produce, a stable fetch, a resolution and a keyed Produce must show survive the wire unchanged (#525, S21). */
class ActionAnswerWireTest {
    private static final ActionRef A = ActionRef.generated(1);

    @Test void everyAnswerOfTheFourthTrancheRoundTripsOverTheWire() {
        var answers = new ActionAnswerOracle(List.of(
                new ActionAnswerOracle.AllAcknowledged(ActionRef.generated(1)),
                new ActionAnswerOracle.NoCompletion(ActionRef.generated(2)),
                new ActionAnswerOracle.OffsetStaged(ActionRef.generated(3)),
                new ActionAnswerOracle.PipelineQuiet(ActionRef.generated(4)),
                new ActionAnswerOracle.FeatureLevel(ActionRef.generated(5), 2),
                new ActionAnswerOracle.TimedProduce(ActionRef.generated(6), 700, OptionalInt.of(2000), OptionalInt.of(1500)),
                new ActionAnswerOracle.TimedProduce(ActionRef.generated(7), 0, OptionalInt.empty(), OptionalInt.empty()),
                new ActionAnswerOracle.StableOffset(ActionRef.generated(8), 0, OptionalLong.of(6)),
                new ActionAnswerOracle.StableOffset(ActionRef.generated(9), 88, OptionalLong.empty()),
                new ActionAnswerOracle.ResolutionAbort(ActionRef.generated(10), true),
                new ActionAnswerOracle.ResolutionAbort(ActionRef.generated(11), false),
                new ActionAnswerOracle.KeyedDestinations(ActionRef.generated(12), List.of(2, 3)),
                new ActionAnswerOracle.KeyedDestinations(ActionRef.generated(13), List.of())));
        var wire = AssertionWireCodec.actionAnswerAssertion(answers);
        assertThat(AssertionWireCodec.actionAnswerOracle(wire)).isEqualTo(answers);
        assertThat(wire.getAnswers(5).getAnswerCase()).isEqualTo(RemoteProto.ActionAnswer.AnswerCase.TIMED_PRODUCE);
    }

    @Test void anAnswerThatStatesNoKindIsRefused() {
        var wire = RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ActionRefs.encode(A))).build();
        assertThatThrownBy(() -> AssertionWireCodec.actionAnswerOracle(wire)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test void aStableOffsetThatContradictsItsErrorIsRefused() {
        var wire = RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ActionRefs.encode(A))
                .setStableOffset(RemoteProto.StableOffsetAnswer.newBuilder().setPartitionError(88).setOffset(3))).build();
        assertThatThrownBy(() -> AssertionWireCodec.actionAnswerOracle(wire)).isInstanceOf(IllegalArgumentException.class);
    }
}
