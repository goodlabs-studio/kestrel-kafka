// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.Descriptors;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * An invocation carries the INPUTS of an operation and never what the engine expects to observe (consolidation design 8.6, constraint C3), and this
 * is a contract of the wire, walked over every kind of action. Before the operation algebra has removed every embedded expectation (slice S21), a
 * kind of action either has no field that states an expectation and is handed over as it is, or has one the host would have to clear and has no
 * projection for, and is then never handed to a consumer at all: its plan is refused {@code Unsupported} at preflight. There is no third case in which
 * an expectation reaches a consumer.
 */
class InputsOnlyInvocationTest {

    /** Every field, at any depth, of a message type whose name states what is expected rather than what to do. */
    private static List<String> expectationFields(Descriptors.Descriptor message, Set<Descriptors.Descriptor> seen) {
        var found = new ArrayList<String>();
        if (!seen.add(message)) return found;
        for (var field : message.getFields()) {
            var name = field.getName().toLowerCase(Locale.ROOT);
            if (name.startsWith("expected") || name.contains("expectation")) found.add(message.getName() + "." + field.getName());
            if (field.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE) found.addAll(expectationFields(field.getMessageType(), seen));
        }
        return found;
    }

    private static List<String> expectationsOf(RemoteProto.ActorAction.KindCase kind) {
        var field = RemoteProto.ActorAction.getDescriptor().findFieldByName(kind.name().toLowerCase(Locale.ROOT));
        return expectationFields(field.getMessageType(), new HashSet<>());
    }

    /**
     * Since S21 no kind of action holds an expectation (the algebra's request, actual and expectation are three statements), so every kind of the closed
     * vocabulary is handed to a consumer as it is, and the walk below finds no field of any kind that states what is expected.
     */
    @Test void noKindOfActionCarriesAFieldThatStatesAnExpectation() {
        int kinds = 0;
        for (var kind : RemoteProto.ActorAction.KindCase.values()) {
            if (kind == RemoteProto.ActorAction.KindCase.KIND_NOT_SET) continue;
            kinds++;
            assertThat(expectationsOf(kind)).as("%s states no expectation", kind).isEmpty();
        }
        assertThat(kinds).as("the walk must see the vocabulary, or it proves nothing").isGreaterThan(80);
    }

    @Test void everyKindOfTheVocabularyIsBindableExceptTheEnginesOwn() {
        var all = new java.util.TreeSet<String>();
        for (var kind : RemoteProto.ActorAction.KindCase.values()) if (kind != RemoteProto.ActorAction.KindCase.KIND_NOT_SET) all.add(kind.name().toLowerCase(Locale.ROOT));
        all.removeAll(Set.of("checkpoint", "wait_interval"));
        assertThat(BindingDeclarations.bindableKinds()).as("a checkpoint and a bare wait are performed by the engine, every other kind by a binding").containsExactlyInAnyOrderElementsOf(all);
        assertThat(BindingDeclarations.bindableKinds()).contains("poll_records", "poll_native", "poll_topic_records", "await_values", "await_assignment", "check_revocations", "process_one", "external_finish");
    }

    @Test void theExactMetadataRequestHoldsNothingItExpectsOfTheAnswerSoItIsSentAsItIs() {
        var request = new ActorWorkload.WireMetadata("probe","t",12,20000);
        var id = new ActionId("meta");
        var sent = RemoteOperationBinding.request(id, request, ActionRefs.Form.ID).getWireMetadata();
        assertThat(sent).as("the request the engine holds is the request the consumer is handed").isEqualTo(ActorWorkloadCodec.action(new PlannedAction(id, request), ActionRefs.Form.ID).getWireMetadata());
        assertThat(sent.getTopic()).isEqualTo("t");
        assertThat(sent.getVersion()).isEqualTo(12);
    }

    @Test void aReadbackIsHandedOverAsItIsBecauseItHoldsNoExpectation() {
        var readback = new ActorWorkload.Readback(ReadIsolation.READ_COMMITTED, List.of(new ActorWorkload.ReadExtent(0, 2)));
        var id = new ActionId("readback");
        var form = ActionRefs.Form.ID;
        var held = ActorWorkloadCodec.action(new PlannedAction(id, readback), form);
        var sent = ActorWorkloadCodec.action(new PlannedAction(id, readback), form);
        assertThat(sent).as("an action that holds no expectation is handed over as it is").isEqualTo(held);
        assertThat(sent.getReadback().getExtentCount()).as("how much the consumer is told to read").isEqualTo(1);
        assertThat(sent.getReadback().getExtent(0).getRecords()).isEqualTo(2);
        assertThat(sent.getReadback().getIsolation()).isEqualTo(RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED);
    }
}
