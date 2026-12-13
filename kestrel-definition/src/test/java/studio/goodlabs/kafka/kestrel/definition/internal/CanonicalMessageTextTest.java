// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The canonical text of a message (the one encoding a definition digest hashes): the grammar stated on its own, with a negative control
 * for each rule that makes it canonical. The golden baseline proves it for every registered revision; these cases state the rule.
 */
class CanonicalMessageTextTest {

    private static RemoteProto.ActionRef ordinal(int n) { return RemoteProto.ActionRef.newBuilder().setId("#" + (n)).build(); }

    private static RemoteProto.ActionRef id(String id) { return RemoteProto.ActionRef.newBuilder().setId(id).build(); }

    @Test void aMessageIsOneEntryPerStatedFieldInFieldNumberOrderWithAFixedScalarGrammar() {
        // ActorWireProduce-like shapes vary; ActorSettleTransaction is { string actor = 1; ActionRef prior = 102; }
        var message = RemoteProto.ActorSettleTransaction.newBuilder().setPrior(ordinal(3)).setActor("writer").build();
        assertThat(CanonicalMessageText.of(message)).isEqualTo("1=s6:writer\n102=r2:#3\n");
    }

    @Test void aStringIsLengthFramedInUtf8BytesSoNoValueCanReadAsAnotherEntry() {
        var tricky = RemoteProto.ActorSettleTransaction.newBuilder().setActor("a\n102=r2:#9").build();
        var framed = CanonicalMessageText.of(tricky);
        assertThat(framed).isEqualTo("1=s11:a\n102=r2:#9\n");
        assertThat(framed).isNotEqualTo(CanonicalMessageText.of(RemoteProto.ActorSettleTransaction.newBuilder().setActor("a").setPrior(ordinal(9)).build()));
        assertThat(CanonicalMessageText.of(RemoteProto.ActorSettleTransaction.newBuilder().setActor("é").build())).isEqualTo("1=s2:é\n");
    }

    @Test void aReferenceIsPrintedAsTheIdItNamesWhicheverWireFormCarriedIt() {
        var byPosition = RemoteProto.ActorSettleTransaction.newBuilder().setActor("w").setPrior(ordinal(3)).build();
        var byFrozenId = RemoteProto.ActorSettleTransaction.newBuilder().setActor("w").setPrior(id("#3")).build();
        var byName = RemoteProto.ActorSettleTransaction.newBuilder().setActor("w").setPrior(id("first")).build();
        assertThat(CanonicalMessageText.of(byPosition)).isEqualTo(CanonicalMessageText.of(byFrozenId));
        assertThat(CanonicalMessageText.of(byName)).isEqualTo("1=s1:w\n102=r5:first\n");
        assertThat(CanonicalMessageText.of(byName)).isNotEqualTo(CanonicalMessageText.of(byFrozenId));
    }

    @Test void aMessageThatHoldsAMessageNestsItBetweenBraces() {
        var action = RemoteProto.ActorAction.newBuilder().setSettleTransaction(RemoteProto.ActorSettleTransaction.newBuilder().setActor("w").setPrior(ordinal(1))).build();
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t").addActions(action).build();
        var text = CanonicalMessageText.of(plan);
        assertThat(text).startsWith("1=s1:t\n");
        assertThat(text).contains("{\n1=s1:w\n102=r2:#1\n}\n");
    }

    @Test void aMapIsSortedByKeyWhateverTheOrderItWasBuiltIn() {
        var ab = RemoteProto.ScenarioDefinition.newBuilder().putArguments("a", "1").putArguments("b", "2").build();
        var ba = RemoteProto.ScenarioDefinition.newBuilder().putArguments("b", "2").putArguments("a", "1").build();
        assertThat(CanonicalMessageText.of(ab)).isEqualTo(CanonicalMessageText.of(ba));
        var other = RemoteProto.ScenarioDefinition.newBuilder().putArguments("a", "2").putArguments("b", "1").build();
        assertThat(CanonicalMessageText.of(other)).isNotEqualTo(CanonicalMessageText.of(ab));
    }

    @Test void presenceIsMeaningAnExplicitDefaultDiffersFromAnAbsentField() {
        var absent = RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId("r").build();
        var zero = RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId("r").setExactly(0).build();
        assertThat(CanonicalMessageText.of(zero)).isNotEqualTo(CanonicalMessageText.of(absent));
        // an implicit-presence field at its default is not stated at all
        assertThat(CanonicalMessageText.of(RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId("r").build()))
                .isEqualTo(CanonicalMessageText.of(RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId("r").build()));
    }

    @Test void aListKeepsItsOrderBecauseTheOrderOfAListIsMeaning() {
        var forward = RemoteProto.ActorWorkload.newBuilder().addInterventionCheckpoints("a").addInterventionCheckpoints("b").build();
        var backward = RemoteProto.ActorWorkload.newBuilder().addInterventionCheckpoints("b").addInterventionCheckpoints("a").build();
        assertThat(CanonicalMessageText.of(forward)).isNotEqualTo(CanonicalMessageText.of(backward));
    }

    @Test void unknownFieldsAreNotPartOfADefinitionAndNeverAppear() {
        var plain = RemoteProto.ActorSettleTransaction.newBuilder().setActor("w").build();
        var unknown = plain.toBuilder().setUnknownFields(UnknownFieldSet.newBuilder()
                .addField(9999, UnknownFieldSet.Field.newBuilder().addVarint(7).build()).build()).build();
        assertThat(CanonicalMessageText.of(unknown)).isEqualTo(CanonicalMessageText.of(plain));
    }

    @Test void bytesAreBase64AndTheTextIsLiteralNotTheProtobufPrinter() {
        var record = RemoteProto.ExpectedLogRecord.newBuilder().setOffset(2).setKey(ByteString.copyFromUtf8("k")).build();
        assertThat(CanonicalMessageText.of(record)).contains("=xaw==\n");
        assertThat(CanonicalMessageText.of(record)).isNotEqualTo(record.toString());
    }

    @Test void aChangeOfAnyReferenceOrValueChangesTheText() {
        var a = RemoteProto.ActorSettleTransaction.newBuilder().setActor("w").setPrior(ordinal(1)).build();
        assertThat(CanonicalMessageText.of(a.toBuilder().setPrior(ordinal(2)).build())).isNotEqualTo(CanonicalMessageText.of(a));
        assertThat(CanonicalMessageText.of(a.toBuilder().setActor("v").build())).isNotEqualTo(CanonicalMessageText.of(a));
    }
}
