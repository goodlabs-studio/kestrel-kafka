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
    private static final ActionRef A = ActionRef.legacy(1);

    @Test void everyAnswerOfTheFourthTrancheRoundTripsOverTheWire() {
        var answers = new ActionAnswerOracle(List.of(
                new ActionAnswerOracle.AllAcknowledged(ActionRef.legacy(1)),
                new ActionAnswerOracle.NoCompletion(ActionRef.legacy(2)),
                new ActionAnswerOracle.OffsetStaged(ActionRef.legacy(3)),
                new ActionAnswerOracle.PipelineQuiet(ActionRef.legacy(4)),
                new ActionAnswerOracle.FeatureLevel(ActionRef.legacy(5), 2),
                new ActionAnswerOracle.TimedProduce(ActionRef.legacy(6), 700, OptionalInt.of(2000), OptionalInt.of(1500)),
                new ActionAnswerOracle.TimedProduce(ActionRef.legacy(7), 0, OptionalInt.empty(), OptionalInt.empty()),
                new ActionAnswerOracle.StableOffset(ActionRef.legacy(8), 0, OptionalLong.of(6)),
                new ActionAnswerOracle.StableOffset(ActionRef.legacy(9), 88, OptionalLong.empty()),
                new ActionAnswerOracle.ResolutionAbort(ActionRef.legacy(10), true),
                new ActionAnswerOracle.ResolutionAbort(ActionRef.legacy(11), false),
                new ActionAnswerOracle.KeyedDestinations(ActionRef.legacy(12), List.of(2, 3)),
                new ActionAnswerOracle.KeyedDestinations(ActionRef.legacy(13), List.of())));
        var wire = AssertionWireCodec.actionAnswerAssertion(answers, ActionRefs.Form.LEGACY_ORDINAL);
        assertThat(AssertionWireCodec.actionAnswerOracle(wire)).isEqualTo(answers);
        assertThat(wire.getAnswers(5).getAnswerCase()).isEqualTo(RemoteProto.ActionAnswer.AnswerCase.TIMED_PRODUCE);
    }

    @Test void anAnswerThatStatesNoKindIsRefused() {
        var wire = RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ActionRefs.encode(A, ActionRefs.Form.LEGACY_ORDINAL))).build();
        assertThatThrownBy(() -> AssertionWireCodec.actionAnswerOracle(wire)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test void aStableOffsetThatContradictsItsErrorIsRefused() {
        var wire = RemoteProto.ActionAnswerAssertion.newBuilder().addAnswers(RemoteProto.ActionAnswer.newBuilder().setAction(ActionRefs.encode(A, ActionRefs.Form.LEGACY_ORDINAL))
                .setStableOffset(RemoteProto.StableOffsetAnswer.newBuilder().setPartitionError(88).setOffset(3))).build();
        assertThatThrownBy(() -> AssertionWireCodec.actionAnswerOracle(wire)).isInstanceOf(IllegalArgumentException.class);
    }
}
