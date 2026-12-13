// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The assertion kinds retired by the oracle consolidation (#525, S19) are not on the wire any more: their numbers are reserved, so a message that
 * still carries one is a message with an assertion of no kind the host knows, refused with {@code INVALID_ARGUMENT} before any change and never read
 * as another kind. The facts they stated are the generic state invariants.
 */
class RetiredAssertionKindsTest {

    /** group_membership, coordinator_moved, group_placement, transaction_placement and transaction_closed. */
    private static final List<Integer> RETIRED = List.of(21, 36, 38, 40, 55);

    private static RemoteProto.ScenarioDefinition definitionWith(RemoteProto.ScenarioAssertion assertion) {
        var scenario = new Scenario("authored.retired-kinds", new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)), Set.of(),
                List.<Step>of(new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.<Assertion>of(new StateInvariantOracle("generic", List.of(new StateInvariant.CoordinatorChanged(CoordinatorKind.GROUP, "g", "a", "b")))), Duration.ofMinutes(1));
        return DefinitionEncoder.authored(new PortableScenario(scenario, new WorkloadContract.Untyped())).toBuilder().clearAssertions().addAssertions(assertion).build();
    }

    /** An assertion whose only content is a field of a retired number carrying an empty message, exactly as an old client would have sent it. */
    private static RemoteProto.ScenarioAssertion stillCarrying(int number) throws Exception {
        var unknown = com.google.protobuf.UnknownFieldSet.newBuilder()
                .addField(number, com.google.protobuf.UnknownFieldSet.Field.newBuilder().addLengthDelimited(ByteString.EMPTY).build()).build();
        return RemoteProto.ScenarioAssertion.parseFrom(unknown.toByteArray());
    }

    @Test
    void aMessageThatStillCarriesARetiredKindIsRefusedAsAnAssertionOfNoKind() throws Exception {
        for (int number : RETIRED) {
            var assertion = stillCarrying(number);
            assertThat(assertion.getKindCase()).as("field " + number).isEqualTo(RemoteProto.ScenarioAssertion.KindCase.KIND_NOT_SET);
            assertThatThrownBy(() -> RemoteScenarios.toPlan(definitionWith(assertion), true)).as("field " + number)
                    .isInstanceOfSatisfying(StatusRuntimeException.class, refused -> {
                        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                        assertThat(refused.getStatus().getDescription()).contains("no assertion kind");
                    });
        }
    }
}
