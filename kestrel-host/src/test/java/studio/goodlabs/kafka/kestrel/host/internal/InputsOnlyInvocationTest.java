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
import studio.goodlabs.kafka.kestrel.domain.scenario.ActionInputs;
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

    @Test void everyKindAConsumerCanBeHandedCarriesNoFieldThatStatesAnExpectation() {
        var bindable = BindingDeclarations.bindableKinds();
        assertThat(bindable).isNotEmpty();
        for (var name : bindable) {
            var kind = RemoteProto.ActorAction.KindCase.valueOf(name.toUpperCase(Locale.ROOT));
            // Readback is the one handed kind whose action holds the records the engine expects: the projection clears them, which the next test shows
            // The exact Metadata request (S13) is the other: its expectation of the answer is cleared too
            if (kind == RemoteProto.ActorAction.KindCase.READBACK || kind == RemoteProto.ActorAction.KindCase.WIRE_METADATA) continue;
            assertThat(expectationsOf(kind)).as("%s is handed to a consumer as it is, so it states no expectation", name).isEmpty();
        }
    }

    @Test void aKindWithAnEmbeddedExpectationIsNeverHandedToAConsumerAndItsPlanIsRefusedAtPreflight() {
        var carriers = new ArrayList<String>();
        for (var kind : RemoteProto.ActorAction.KindCase.values()) {
            if (kind == RemoteProto.ActorAction.KindCase.KIND_NOT_SET) continue;
            if (!expectationsOf(kind).isEmpty()) carriers.add(kind.name().toLowerCase(Locale.ROOT));
        }
        assertThat(carriers).as("the kinds that embed an expectation are many, so a guard that finds none is broken").hasSizeGreaterThan(10);
        assertThat(BindingDeclarations.bindableKinds()).as("no kind that embeds an expectation can be registered as an operation a consumer is handed")
                .doesNotContainAnyElementsOf(carriers.stream().filter(k -> !k.equals("wire_metadata")).toList());
        assertThat(carriers).as("the exact Metadata request embeds an expectation and has a projection that clears it").contains("wire_metadata");
        // and the domain projection agrees: none of them has an inputs-only form, so the engine's admission refuses the plan
        assertThat(ActionInputs.projectable(new ActorWorkload.PollRecords("reader", List.of(new ActorWorkload.OffsetValue(0, 0, "v")), 0, 1000))).isFalse();
        assertThat(ActionInputs.projectable(new ActorWorkload.WireProduce("wire", 0, 7, "v", 1000))).as("an exact-wire request is the input, its response is reported").isTrue();
    }

    @Test void theExactMetadataRequestHasWhatItExpectsOfTheAnswerClearedBeforeItIsSent() {
        var expected = new ActorWorkload.WireMetadata("probe", "t", 12, 3, List.of(new ActorWorkload.MetadataPartition(0, 0, java.util.OptionalInt.of(1), List.of(1), List.of())),
                List.of(2), 20000);
        var id = new ActionId("meta");
        var held = ActorWorkloadCodec.action(new PlannedAction(id, expected), ActionRefs.Form.ID).getWireMetadata();
        assertThat(held.getExpectedTopicError()).as("what the engine holds").isEqualTo(3);
        assertThat(held.getPartitionsCount()).isEqualTo(1);
        var sent = RemoteOperationBinding.request(id, ActionInputs.of(expected), ActionRefs.Form.ID).getWireMetadata();
        assertThat(sent.hasExpectedTopicError()).as("what the consumer is told: not even that no error is expected").isFalse();
        assertThat(sent.getPartitionsCount()).isZero();
        assertThat(sent.getAbsentBrokersCount()).isZero();
        assertThat(sent.getTopic()).isEqualTo("t");
        assertThat(sent.getVersion()).isEqualTo(12);
    }

    @Test void theOneHandedKindThatHoldsAnExpectationHasItClearedBeforeItIsSent() {
        var expected = List.of(new Catalogue.ExpectedRecord(0, 0, null, "a"), new Catalogue.ExpectedRecord(0, 1, "k", "b"));
        var readback = new ActorWorkload.Readback(ReadIsolation.READ_COMMITTED, expected);
        var id = new ActionId("readback");
        var plan = new PlannedAction(id, readback);
        var form = ActionRefs.Form.ID;
        assertThat(ActorWorkloadCodec.action(plan, form).getReadback().getRecordsCount()).as("what the engine holds").isEqualTo(2);
        var sent = ActorWorkloadCodec.action(new PlannedAction(id, ActionInputs.of(readback)), form);
        assertThat(sent.getReadback().getRecordsCount()).as("what the consumer is told").isZero();
        assertThat(sent.getReadback().getIsolation()).isEqualTo(RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED);
    }
}
