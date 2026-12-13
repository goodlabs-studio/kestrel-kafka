// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The legacy digest projection (consolidation design 5.4, C4) prints what the encoder hashed before action ids existed: the original
 * field name and number for every reference, the original place in the field order, and the protobuf text printer for everything else.
 * The golden baseline proves it for every registered revision; these cases state the rule on its own and carry its negative controls.
 */
class LegacyDigestTextTest {

    private static RemoteProto.ActionRef ordinal(int n) { return RemoteProto.ActionRef.newBuilder().setOrdinal(n).build(); }

    @Test void aMessageWithoutReferencesIsPrintedExactlyAsTheProtobufPrinterDoes() {
        var message = RemoteProto.ActorProduce.newBuilder().setActor("writer").setTimeoutMillis(1000).build();
        assertThat(LegacyDigestText.print(message)).isEqualTo(message.toString());
        assertThat(LegacyDigestText.text(message, true)).isEqualTo(message.toString());
    }

    @Test void aReferenceIsPrintedAsTheOriginalScalarFieldAtItsOriginalPlace() {
        // ActorSettleTransaction was { string actor = 1; uint32 prior_ordinal = 2; }
        var message = RemoteProto.ActorSettleTransaction.newBuilder().setActor("writer").setPrior(ordinal(3)).build();
        assertThat(LegacyDigestText.print(message)).isEqualTo("actor: \"writer\"\nprior_ordinal: 3\n");
        // ActorAwaitRawProduce was { string actor = 1; uint32 start_ordinal = 2; optional int32 response_error = 3; uint32 disconnect_witness_millis = 4; }
        // (its response_error is reserved: the response it must have is the definition's RawDisconnectAssertion)
        var raw = RemoteProto.ActorAwaitRawProduce.newBuilder().setActor("p").setStart(ordinal(2)).setDisconnectWitnessMillis(100).build();
        assertThat(LegacyDigestText.print(raw)).isEqualTo("actor: \"p\"\nstart_ordinal: 2\ndisconnect_witness_millis: 100\n");
    }

    @Test void aReferenceIsPrintedInsideANestedMessageAtTheDepthOfItsParent() {
        var action = RemoteProto.ActorAction.newBuilder().setSettleTransaction(RemoteProto.ActorSettleTransaction.newBuilder().setActor("w").setPrior(ordinal(1))).build();
        var plan = RemoteProto.ActorWorkload.newBuilder().setTopic("t").addActions(action).build();
        assertThat(LegacyDigestText.print(plan)).isEqualTo("topic: \"t\"\nactions {\n  settle_transaction {\n    actor: \"w\"\n    prior_ordinal: 1\n  }\n}\n");
    }

    @Test void aMessageThatCarriesAnIdIsNotInTheLegacyFormAndIsNeverProjected() {
        var named = RemoteProto.ActorSettleTransaction.newBuilder().setActor("w").setPrior(RemoteProto.ActionRef.newBuilder().setId("first")).build();
        assertThatThrownBy(() -> LegacyDigestText.print(named)).isInstanceOf(IllegalStateException.class).hasMessageContaining("legacy-ordinal form");
        var action = RemoteProto.ActorAction.newBuilder().setId("a").setClose(RemoteProto.ActorRef.newBuilder().setActor("w")).build();
        assertThatThrownBy(() -> LegacyDigestText.print(action)).isInstanceOf(IllegalStateException.class);
    }

    @Test void thePrintedTextOfAProjectedMessageDiffersWhenAnyReferenceDoes() {
        var a = RemoteProto.ActorSettleTransaction.newBuilder().setActor("w").setPrior(ordinal(1)).build();
        var b = a.toBuilder().setPrior(ordinal(2)).build();
        assertThat(LegacyDigestText.print(a)).isNotEqualTo(LegacyDigestText.print(b));
    }
}
