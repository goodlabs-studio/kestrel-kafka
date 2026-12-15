// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.api.OperationBinding.Capabilities;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReadAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.ClientOperationAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import org.junit.jupiter.api.Tag;

/**
 * Multi-topic addressing for a consumer's own implementation (#525, S17). One producer sends to the primary topic and to a second topic of the
 * cluster; the binding below is a script, because the point is what the engine does with what it reports: it is handed the topic each send
 * addresses, and the receipt of a send is admitted only for that topic. The negative controls are the two ways per-topic evidence can be wrong:
 * attributed to another topic, and absent.
 */
@Tag("slice:S17")
class TopicAddressingBindingTest {
    private static final Duration BOUND = Duration.ofSeconds(30);

    private static PortableScenario definition() {
        var spec = new ClusterSpecification(1, List.of(new TopicSpec("plain", 1), new TopicSpec("audit", 2)), KafkaTarget.of(4, 1));
        var authored = new PlanBuilder();
        authored.operation(new ActorWorkload.Open("writer"));
        authored.operation(new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "v")), 0, TopicRef.primary()));
        authored.operation(new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(1), "a")), 0, TopicRef.named("audit")));
        authored.operation(new ActorWorkload.Readback(ReadIsolation.READ_UNCOMMITTED, List.of(new ActorWorkload.ReadExtent(0, 1))))
                .expecting(studio.goodlabs.kafka.kestrel.domain.scenario.Expect.readback(ReadIsolation.READ_UNCOMMITTED, List.of(new Catalogue.ExpectedRecord(0, 0, null, "v"))));
        authored.operation(new ActorWorkload.Close("writer"));
        var plan = authored.build("plain", List.of(ActorWorkload.Actor.producer("writer", 1)));
        var steps = List.<Step>of(new Step.StartWorkload(), new Step.AwaitWorkload());
        var scenario = new Scenario("multi-topic-binding", spec, Set.of(), steps,
                List.of(authored.assertions("plain").reads().orElseThrow(), ClientOperationAdmission.oracle(plan).orElseThrow()), Duration.ofSeconds(20));
        return new PortableScenario(scenario, new WorkloadContract.ActorPlan(plan));
    }

    private static final class Script implements OperationBinding {
        final List<ActorWorkload.Action> handed = new CopyOnWriteArrayList<>();
        /** The topic the binding says the second send was acknowledged on, and whether it reports that send at all. */
        String auditAckedOn = "audit";
        boolean reportAudit = true;

        @Override public ClientProfile clientProfile() { return ExternalRunCases.CLIENT; }
        @Override public Capabilities capabilities() {
            return Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Produce.class, ActorWorkload.Readback.class, ActorWorkload.Close.class);
        }
        @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) {
            return new Session() {
                ActionId readId;
                final List<ClientOperationReport.Receipt> sent = new ArrayList<>();
                int sends;
                @Override public void execute(ActionId id, ActorWorkload.Action inputs) {
                    handed.add(inputs);
                    if (inputs instanceof ActorWorkload.Readback) readId = id;
                    if (inputs instanceof ActorWorkload.Produce produce) {
                        boolean audit = sends++ == 1;
                        if (audit && !reportAudit) return;
                        var topic = audit ? auditAckedOn : "plain";
                        sent.add(new ClientOperationReport.Produced(id, produce.actor(), produce.records().stream().map(r -> new ClientOperationReport.Ack(
                                topic, r.partition() instanceof ActorWorkload.Fixed f ? f.partition() : 0, 0, r.key(), r.value(), "")).toList()));
                    }
                }
                @Override public List<WorkloadObservations> reports() {
                    var reports = new ArrayList<WorkloadObservations>();
                    // a claim is made when its operation completes: the engine reads the snapshot as each invocation returns
                    if (!sent.isEmpty()) reports.add(new ClientOperationReport(sent));
                    if (readId != null) reports.add(new ActorReadReport(List.of(new ActorReadReport.Read(readId, ActorReadReport.Kind.READBACK, ReadIsolation.READ_UNCOMMITTED, 0,
                            List.of(new ActorReadReport.ObservedRecord("plain", 0, 0, null, "v"))))));
                    return reports;
                }
                @Override public void close() {}
            };
        }
    }

    private static ScenarioOutcome run(Script binding) throws Exception {
        var backend = new ExternalRunCases.Provider();
        try (var registry = BackendRegistry.of(List.of(backend)); var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            return kestrel.scenarios().run(ExecutionRequest.of(definition()).on(ExecutionTarget.of(backend.name())).operations(binding), BOUND).scenario().outcome();
        }
    }

    @Test void theBindingIsHandedTheTopicEachSendAddressesAndItsReceiptsPerTopicPass() throws Exception {
        var binding = new Script();
        var outcome = run(binding);
        assertInstanceOf(ScenarioOutcome.Passed.class, outcome, outcome.toString());
        var sends = binding.handed.stream().filter(ActorWorkload.Produce.class::isInstance).map(ActorWorkload.Produce.class::cast).toList();
        assertEquals(List.of(TopicRef.primary(), TopicRef.named("audit")), sends.stream().map(ActorWorkload.Produce::topic).toList());
    }

    @Test void aSendAcknowledgedOnAnotherTopicThanTheOneItAddressedIsRejectedNotPassed() throws Exception {
        var binding = new Script();
        binding.auditAckedOn = "plain";
        var outcome = run(binding);
        var invalid = assertInstanceOf(ScenarioOutcome.Invalid.class, outcome, outcome.toString());
        assertTrue(invalid.detail().contains("Produce receipt"), "the refusal names the receipt that is not the record the action sent: " + invalid);
    }

    @Test void aSendWithNoReceiptOfItsOwnIsInvalidEvenWhenTheOtherTopicsEvidenceIsComplete() throws Exception {
        var binding = new Script();
        binding.reportAudit = false;
        var outcome = run(binding);
        var invalid = assertInstanceOf(ScenarioOutcome.Invalid.class, outcome, outcome.toString());
        assertTrue(invalid.detail().contains("Produce"), invalid.toString());
    }
}
