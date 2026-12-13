// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;

import org.junit.jupiter.api.Test;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

class ActorWorkloadCodecTest {
    @Test void everyPublishedCatalogueDefinitionEncodesAndDecodesWithoutLosingActorPlan(){
        for(var entry:Catalogue.list()){
            var label=entry.id()+"@"+entry.revision();
            var d=assertDoesNotThrow(()->DefinitionEncoder.definition(entry),label);
            var plan=assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true),label);
            assertEquals(entry.scenario().cluster().target(),plan.scenario().cluster().target(),label);
            if(entry.actorWorkload().isPresent())assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()),label);
        }
    }
    @Test void controllerAndCapacityDefinitionsRoundTripWithoutLosingStimuli(){
        for(String id:java.util.List.of("consumer.group-capacity-retained","metadata.controller-advertisement-follow","metadata.broker-directory-omission")){
            var entry=Catalogue.instantiate(id,Catalogue.list().stream().filter(e->e.id().equals(id)).findFirst().orElseThrow().revision(),Map.of());var d=DefinitionEncoder.definition(entry);
            assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
            var plan=RemoteScenarios.toPlan(d,true);assertEquals(entry.scenario().cluster().target(),plan.scenario().cluster().target());
            if(id.startsWith("consumer")){
                assertEquals("1",d.getCluster().getBrokerSettingsMap().get("group.max.size"));
                assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setCluster(d.getCluster().toBuilder().clearBrokerSettings()).build()));
            }else if(id.contains("controller")){
                assertEquals(entry.scenario().steps(),plan.scenario().steps());
                var b=d.toBuilder();var a=b.getWorkloadBuilder().getActorPlanBuilder().getActionsBuilderList().stream().filter(RemoteProto.ActorAction.Builder::hasControllerExchange).findFirst().orElseThrow();
                a.getControllerExchangeBuilder().setBroker(2);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(b.build()));
                var assertions=d.toBuilder();assertions.getAssertionsBuilderList().stream().filter(RemoteProto.ScenarioAssertion.Builder::hasControllerCreate).findFirst().orElseThrow().getControllerCreateBuilder().setReceiving(2);
                assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(assertions.build()));
            }
        }
    }
    @Test void resolutionAndAckDefinitionsRoundTripAndBindContracts(){
        for(String id:java.util.List.of("transaction.leader-crash-atomicity","transaction.coordinator-restart-atomicity","transaction.coordinator-restart-abort","transaction.unknown-producer-recovery","transaction.group-coordinator-move-atomicity","produce.acknowledgment-modes","metadata.broker-directory-omission")){
            var entry=Catalogue.instantiate(id,Catalogue.list().stream().filter(e->e.id().equals(id)).findFirst().orElseThrow().revision(),Map.of());var d=DefinitionEncoder.definition(entry);
            assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
            var w=d.getWorkload().getActorPlan().toBuilder();boolean found=false;
            for(int i=0;i<w.getActionsCount();i++){var a=w.getActionsBuilder(i);if(a.hasResolveTransaction()){a.getResolveTransactionBuilder().setCommitMillis(11000);found=true;break;}if(a.hasWireAcksProduce()){a.getWireAcksProduceBuilder().setTimeoutMillis(21000);found=true;break;}}
            if(found)assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
            var b=d.toBuilder();found=false;for(int i=0;i<b.getAssertionsCount();i++){var a=b.getAssertionsBuilder(i);if(a.hasTransactionResolution()){a.getTransactionResolutionBuilder().getLogsBuilder(0).addCommitted("different");found=true;break;}if(a.hasStateInvariant()){var si=a.getStateInvariantBuilder();for(int k=0;k<si.getInvariantsCount();k++)if(si.getInvariants(k).hasTransactionResolved()){si.getInvariantsBuilder(k).getTransactionResolvedBuilder().setTransactionalId("other");found=true;break;}if(found)break;}if(a.hasWireAcks()){a.getWireAcksBuilder().setVersion(8);found=true;break;}}
            if(found)assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(b.build()));
        }
    }
    @Test void liveTopologyDefinitionsRoundTripAndBindProfiles(){
        for(String id:java.util.List.of("client.broker-incarnation-recovery","client.broker-retirement-recovery","client.new-broker-discovery","metadata.partition-growth-live-clients")){
            var entry=Catalogue.instantiate(id,Catalogue.list().stream().filter(e->e.id().equals(id)).findFirst().orElseThrow().revision(),Map.of());var d=DefinitionEncoder.definition(entry);
            assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
            assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
            var w=d.getWorkload().getActorPlan().toBuilder();boolean found=false;
            for(int i=0;i<w.getActionsCount();i++){var a=w.getActionsBuilder(i);if(a.hasOpenKeyedProducer()){a.getOpenKeyedProducerBuilder().setMetadataMaxAgeMillis(2500);found=true;break;}if(a.hasOpenDirectConsumer()){a.getOpenDirectConsumerBuilder().setMetadataMaxAgeMillis(2500);found=true;break;}}
            assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
            var b=d.toBuilder();found=false;
            for(int i=0;i<b.getAssertionsCount();i++){var a=b.getAssertionsBuilder(i);if(a.hasBrokerLifecycle()){a.getBrokerLifecycleBuilder().setTerminal("other");found=true;break;}if(a.hasKeyedLog()){a.getKeyedLogBuilder().setLogWitnesses(0,"other");found=true;break;}}
            assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(b.build()));
        }
    }

    @Test void outageWireDefinitionsRoundTripAndBindNewContracts(){
        for(String id:java.util.List.of("produce.crash-after-apply-election","produce.leader-outage-bootstrap-up","produce.mixed-topic-outcomes","client.throttle-response-and-recovery","fetch.abandoned-native-poll")){
            var entry=Catalogue.instantiate(id,Catalogue.list().stream().filter(e->e.id().equals(id)).findFirst().orElseThrow().revision(),Map.of());var d=DefinitionEncoder.definition(entry);
            assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
            assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
            var w=d.getWorkload().getActorPlan().toBuilder();boolean found=false;
            for(int i=0;i<w.getActionsCount();i++){var a=w.getActionsBuilder(i);
                if(a.hasWireBatchProduce()){a.getWireBatchProduceBuilder().setTimeoutMillis(21000);found=true;break;}
                if(a.hasWireThrottleProbe()){a.getWireThrottleProbeBuilder().setTimeoutMillis(21000);found=true;break;}
                if(a.hasOpenAbandonablePoll()){a.getOpenAbandonablePollBuilder().setFetchMaxWaitMillis(29000);found=true;break;}
                if(a.hasWireMetadata() && a.getWireMetadata().getRetryFreshTransport()){a.getWireMetadataBuilder().setRetryFreshTransport(false);found=true;break;}}
            if(found)assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
            var b=d.toBuilder();found=false;
            for(int i=0;i<b.getAssertionsCount();i++){var a=b.getAssertionsBuilder(i);
                if(a.hasConnectionRejection()){a.getConnectionRejectionBuilder().setMinimum(2);found=true;break;}
                if(a.hasBatchProduce()){a.getBatchProduceBuilder().setBroker(1);found=true;break;}
                if(a.hasAppliedResponse()){a.getAppliedResponseBuilder().setBroker(1);found=true;break;}}
            if(found)assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(b.build()));
        }
    }
    @Test void nativeRecoveryDefinitionsRoundTripAndBindNewFields(){
        for(String id:java.util.List.of("consumer.isolated-coordinator-move","consumer.duplicate-static-fencing","consumer.coordinator-outage-expiry","client.native-version-broker-roll","fetch.truncation-reset-policy","produce.first-init-loss-unknown-id")){
            var entry=Catalogue.instantiate(id,Catalogue.list().stream().filter(e->e.id().equals(id)).findFirst().orElseThrow().revision(),Map.of());var d=DefinitionEncoder.definition(entry);
            assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
            assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
            var w=d.getWorkload().getActorPlan().toBuilder();boolean found=false;
            for(int i=0;i<w.getActionsCount();i++){var a=w.getActionsBuilder(i);
                if(a.hasCheckConsumerErrors()){a.getCheckConsumerErrorsBuilder().setTimeoutMillis(9999);found=true;break;}
                if(a.hasPollRecords() && a.getPollRecords().getErrorPolicy()!=RemoteProto.PollErrorPolicy.POLL_ERROR_POLICY_UNSPECIFIED){a.getPollRecordsBuilder().setErrorPolicy(RemoteProto.PollErrorPolicy.POLL_ERROR_POLICY_UNSPECIFIED);found=true;break;}}
            if(found)assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
            var b=d.toBuilder();found=false;
            for(int i=0;i<b.getAssertionsCount();i++){var a=b.getAssertionsBuilder(i);
                if(a.hasGroupResponse()){a.getGroupResponseBuilder().setErrorCode(99);found=true;break;}
                if(a.hasGroupOutage()){a.getGroupOutageBuilder().setGroup("other");found=true;break;}
                if(a.hasFaultResult()){a.getFaultResultBuilder().setApiKey(99);found=true;break;}}
            if(found)assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(b.build()));
        }
    }
    @Test void continuityDefinitionsRoundTripAndBindNewAssertionsAndActions(){
        for(String id:java.util.List.of("fetch.session-pause-resume","fetch.session-partition-move","metadata.deleted-subscription-topic","metadata.leader-epoch-history")){
            var entry=Catalogue.instantiate(id,Catalogue.list().stream().filter(e->e.id().equals(id)).findFirst().orElseThrow().revision(),Map.of());var d=DefinitionEncoder.definition(entry);
            assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
            assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
            var w=d.getWorkload().getActorPlan().toBuilder();boolean found=false;
            for(int i=0;i<w.getActionsCount();i++){var a=w.getActionsBuilder(i);
                if(a.hasSetFetchPaused()){for(int j=0;j<w.getActionsCount();j++)if(w.getActions(j).hasSetFetchPaused()&&!w.getActions(j).getSetFetchPaused().getPartitionsList().contains(7))w.getActionsBuilder(j).getSetFetchPausedBuilder().addPartitions(7);found=true;break;}
                if(a.hasOpenSubscription()){a.getOpenSubscriptionBuilder().setFetchMaxWaitMillis(600);found=true;break;}
                if(a.hasCaptureLeaderEpoch()){a.getCaptureLeaderEpochBuilder().setTimeoutMillis(21000);found=true;break;}}
            if(found)assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
            var a=d.toBuilder();found=false;
            for(int i=0;i<a.getAssertionsCount();i++){var x=a.getAssertionsBuilder(i);if(x.hasFetchForgotten()){x.getFetchForgottenBuilder().setMinimumForgotten(2);found=true;break;}if(x.hasFetchSessionMove()){x.getFetchSessionMoveBuilder().setNewBroker(2);found=true;break;}if(x.hasLeaderEpochHistory()){x.getLeaderEpochHistoryBuilder().setRequests(5);found=true;break;}}
            if(found)assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(a.build()));
        }
    }

    @Test void topicLifecycleRoundTripsAndBindsItsNewFieldsToDigest(){
        for(String id:java.util.List.of("metadata.concurrent-auto-create","metadata.create-after-discovery","metadata.auto-create-transient","metadata.missing-topic-bounded")){
            var entry=Catalogue.instantiate(id,Catalogue.list().stream().filter(e->e.id().equals(id)).findFirst().orElseThrow().revision(),Map.of());var d=DefinitionEncoder.definition(entry);
            assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
            assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
            assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(d.getWorkload().getActorPlan().toBuilder().setInitiallyAbsentPartitions(2))).build()));
            var w=d.getWorkload().getActorPlan().toBuilder();boolean found=false;
            for(int i=0;i<w.getActionsCount();i++)if(w.getActions(i).hasOpenDiscovery()){
                w.getActionsBuilder(i).getOpenDiscoveryBuilder().setMetadataMinAgeMillis(500);found=true;break;
            }
            assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
        }
    }

    @Test void batchOffsetAndTransactionPlacementRoundTripAndAreDigestBound(){
        for(String id:java.util.List.of("consumer.mixed-offset-fetch","coordinator.ordered-directory-batches")){
            var entry=Catalogue.instantiate(id,Catalogue.list().stream().filter(e->e.id().equals(id)).findFirst().orElseThrow().revision(),Map.of());var definition=DefinitionEncoder.definition(entry);
            assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(definition.getWorkload().getActorPlan()));
            assertDoesNotThrow(()->RemoteScenarios.toPlan(definition,true));
            var assertions=definition.toBuilder();boolean found=false;
            for(int i=0;i<assertions.getAssertionsCount();i++){
                var a=assertions.getAssertionsBuilder(i);
                if(a.hasBatchOffsetFetch()){a.getBatchOffsetFetchBuilder().getGroupsBuilder(0).setOffset(99);found=true;break;}
                if(a.hasStateInvariant()){var si=a.getStateInvariantBuilder();for(int k=0;k<si.getInvariantsCount();k++)if(si.getInvariants(k).hasCoordinatorIs()){si.getInvariantsBuilder(k).getCoordinatorIsBuilder().setBroker(2);found=true;break;}if(found)break;}
            }
            assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(definition),Fingerprint.ofDefinition(assertions.build()));
            if(id.startsWith("consumer")){
                var w=definition.getWorkload().getActorPlan().toBuilder();found=false;
                for(int i=0;i<w.getActionsCount();i++)if(w.getActions(i).hasBatchOffsetFetch()){w.getActionsBuilder(i).getBatchOffsetFetchBuilder().setTimeoutMillis(30000);found=true;break;}
                assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(definition),Fingerprint.ofDefinition(definition.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
            }else{
                var d=definition.toBuilder();found=false;
                for(int i=0;i<d.getStepsCount();i++)if(d.getSteps(i).hasPlaceTransactionCoordinator()){d.getStepsBuilder(i).getPlaceTransactionCoordinatorBuilder().setBroker(2);found=true;break;}
                assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(definition),Fingerprint.ofDefinition(d.build()));
            }
        }
    }

    @Test void mixedCoordinatorBindingRoundTripAndDigest(){
        var entry=Catalogue.instantiate("consumer.mixed-coordinator-discovery","5",Map.of());
        var d=DefinitionEncoder.definition(entry);
        assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
        var w=d.getWorkload().getActorPlan().toBuilder();boolean found=false;
        for(int i=0;i<w.getActionsCount();i++)if(w.getActions(i).hasBindGroupCoordinator()){
            found=true;w.getActionsBuilder(i).getBindGroupCoordinatorBuilder().setTimeoutMillis(25000);break;
        }
        assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
        var a=d.toBuilder();found=false;
        for(int i=0;i<a.getAssertionsCount();i++)if(a.getAssertions(i).hasGroupBinding()){
            found=true;a.getAssertionsBuilder(i).getGroupBindingBuilder().setBroker(2);break;
        }
        assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(a.build()));
    }

    @Test void coordinatorLookupAndBoundInitRoundTripAndAreDigestBound() {
        var entry=Catalogue.instantiate("transaction.coordinator-discovery","4",Map.of());
        var d=DefinitionEncoder.definition(entry);
        assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
        var w=d.getWorkload().getActorPlan().toBuilder(); boolean found=false;
        for(int i=0;i<w.getActionsCount();i++)if(w.getActions(i).hasLookupCoordinator()) {
            found=true;w.getActionsBuilder(i).getLookupCoordinatorBuilder().setTimeoutMillis(25000);
        }
        assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
        var a=d.toBuilder();found=false;
        for(int i=0;i<a.getAssertionsCount();i++)if(a.getAssertions(i).hasCoordinatorInit()){
            found=true;a.getAssertionsBuilder(i).getCoordinatorInitBuilder().setExpectedError(42);break;
        }
        assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(a.build()));
    }

    @Test void transactionCoordinatorAndMultiTopicReadbackRoundTripAndAreDigestBound() {
        var entry=Catalogue.instantiate("transaction.classic-coordinator-move","5",Map.of());
        var definition=DefinitionEncoder.definition(entry);
        assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(definition.getWorkload().getActorPlan()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(definition,true));
        var a=definition.toBuilder();
        boolean found=false;
        for(int i=0;i<a.getAssertionsCount();i++) if(a.getAssertions(i).hasTransactionCoordinatorRecovery()) {
            found=true;
            a.getAssertionsBuilder(i).getTransactionCoordinatorRecoveryBuilder().setMoved("other-witness");
        }
        assertTrue(found);
        assertNotEquals(Fingerprint.ofDefinition(definition),Fingerprint.ofDefinition(a.build()));
        var w=definition.getWorkload().getActorPlan().toBuilder();found=false;
        for(int i=0;i<w.getActionsCount();i++) if(w.getActions(i).hasReadTopics()) {
            found=true;
            w.getActionsBuilder(i).getReadTopicsBuilder().getTopicsBuilder(1).getRecordsBuilder(0).setValue("wrong");
        }
        assertTrue(found);
        assertNotEquals(Fingerprint.ofDefinition(definition),Fingerprint.ofDefinition(definition.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
        var t=RemoteProto.StateQuery.newBuilder().setTopology(RemoteProto.TopologyQuery.newBuilder().addGroups("same").addTransactionalIds("same")).build();
        assertEquals(new studio.goodlabs.kafka.kestrel.domain.state.StateQuery.Topology(java.util.Set.of(),java.util.Set.of("same"),java.util.Set.of("same")),RemoteWitnesses.query(t));
        assertThrows(RuntimeException.class,()->RemoteWitnesses.query(t.toBuilder().setTopology(t.getTopology().toBuilder().addTransactionalIds("same")).build()));
    }

    @Test void abortableCommitErrorAndCorrelatedResponseErrorAreDigestBound() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("transaction.abortable-end-recovery","5",Map.of()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
        // the commit error the experiment requires is the definition's statement of the answer, bound into the digest beside the request
        var changedAnswer=d.toBuilder(); boolean answered=false;
        for(int i=0;i<changedAnswer.getAssertionsCount();i++) if(changedAnswer.getAssertions(i).hasActionAnswer()) {
            var answers=changedAnswer.getAssertionsBuilder(i).getActionAnswerBuilder();
            for(int k=0;k<answers.getAnswersCount();k++) if(answers.getAnswers(k).hasCommitAttempt()) {
                answered=true; assertEquals(120,answers.getAnswers(k).getCommitAttempt().getError());
                answers.getAnswersBuilder(k).getCommitAttemptBuilder().setError(90);
            }
        }
        assertTrue(answered);
        assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(changedAnswer.build()));
        var b=d.toBuilder(); boolean found=false;
        for(int i=0;i<b.getAssertionsCount();i++) if(b.getAssertions(i).hasTransactionRequest() && b.getAssertions(i).getTransactionRequest().hasFaultError()) {
            found=true; assertEquals(120,b.getAssertions(i).getTransactionRequest().getFaultError());
            b.getAssertionsBuilder(i).getTransactionRequestBuilder().setFaultError(90);
        }
        assertTrue(found); assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(b.build()));
    }
    @Test void nativeIdentityAndTransactionalOffsetObligationsAreDigestBound() {
        var n=DefinitionEncoder.definition(Catalogue.instantiate("transaction.native-produce-identity","4",Map.of()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(n,true));
        var wrong=n.toBuilder();
        for(int i=0;i<wrong.getAssertionsCount();i++) if(wrong.getAssertions(i).hasNativeProducerIdentity()) wrong.getAssertionsBuilder(i).getNativeProducerIdentityBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(1));
        assertNotEquals(Fingerprint.ofDefinition(n),Fingerprint.ofDefinition(wrong.build()));
        assertThrows(RuntimeException.class,()->RemoteScenarios.toPlan(wrong.build(),true));
        var s=DefinitionEncoder.definition(Catalogue.instantiate("consumer.transactional-offset-stability","3",Map.of()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(s,true));
        var w=s.getWorkload().getActorPlan().toBuilder();
        for(int i=0;i<w.getActionsCount();i++) if(w.getActions(i).hasTransactionExchange() && w.getActions(i).getTransactionExchange().hasTransactionTimeoutMillis()) {
            assertEquals(30000,w.getActions(i).getTransactionExchange().getTransactionTimeoutMillis());
            w.getActionsBuilder(i).getTransactionExchangeBuilder().setTransactionTimeoutMillis(31000);
            assertNotEquals(Fingerprint.ofDefinition(s),Fingerprint.ofDefinition(s.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
            return;
        }
        fail("missing explicit transaction timeout");
    }
    @Test void transactionExpiryProfileAndWaitAreDigestBound() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("transaction.broker-timeout-recovery","5",Map.of()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
        var w=d.getWorkload().getActorPlan().toBuilder();
        assertEquals(2000,w.getActors(0).getTransactionTimeoutMillis());
        w.getActorsBuilder(0).setTransactionTimeoutMillis(3000);
        assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
        var b=d.toBuilder();
        for(int i=0;i<b.getStepsCount();i++) if(b.getSteps(i).hasAwaitTransactionExpiry()) {
            b.getStepsBuilder(i).getAwaitTransactionExpiryBuilder().setTimeoutMillis(61000);
            assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(b.build()));
            b.getStepsBuilder(i).getAwaitTransactionExpiryBuilder().setPriorWitness("missing");
            assertThrows(RuntimeException.class,()->RemoteScenarios.toPlan(b.build(),true));
            return;
        }
        fail("expiry wait missing");
    }
    @Test void actorCatalogueDefinitionsRoundTripAndValidate() {
        for(var entry:Catalogue.list()) if(entry.actorWorkload().isPresent()) {
            var definition=DefinitionEncoder.definition(entry);
            assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(definition.getWorkload().getActorPlan()));
            assertDoesNotThrow(()->RemoteScenarios.toPlan(definition,true));
        }
    }
    @Test void fetchSessionScopeAndWaitAndErrorSurviveCatalogueEncoding() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("fetch.session-id-recovery","2",Map.of()));
        var arm=d.getStepsList().stream().filter(RemoteProto.ScenarioStep::hasArm).findFirst().orElseThrow().getArm().getRule().getSelector();
        assertTrue(arm.hasBrokerId());assertEquals(0,arm.getBrokerId());assertTrue(arm.getIncludePending());
        assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
        var changed=d.toBuilder();
        for(int i=0;i<changed.getStepsCount();i++) if(changed.getSteps(i).hasAwaitIncrementalFetch()) changed.getStepsBuilder(i).getAwaitIncrementalFetchBuilder().setTimeoutMillis(44000);
        assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(changed.build()));
        changed=d.toBuilder();
        for(int i=0;i<changed.getAssertionsCount();i++) if(changed.getAssertions(i).hasFetchSession()) changed.getAssertionsBuilder(i).getFetchSessionBuilder().setErrorCode(71);
        assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(changed.build()));
        var move=DefinitionEncoder.definition(Catalogue.instantiate("fetch.triggered-leader-move","3",Map.of()));
        var scoped=move.getStepsList().stream().filter(RemoteProto.ScenarioStep::hasArm).findFirst().orElseThrow().getArm().getRule().getSelector();
        assertTrue(scoped.hasBrokerId());assertEquals(0,scoped.getBrokerId());assertFalse(scoped.getIncludePending());
    }
    @Test void keyedInputsPreservePresenceAndFingerprint() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("fetch.compaction-offset-gaps","3",Map.of()));
        var w=d.getWorkload().getActorPlan().toBuilder();
        for(int i=0;i<w.getActionsCount();i++) if(w.getActions(i).hasProduce()) {
            var r=w.getActionsBuilder(i).getProduceBuilder().getRecordsBuilder(0);
            assertTrue(r.hasKey());
            r.setKey("");
            assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(w)).build()));
            assertEquals("",((studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Produce)ActorWorkloadCodec.decode(w.build()).operations().get(i)).records().get(0).key());
            r.clearKey();
            assertNull(((studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Produce)ActorWorkloadCodec.decode(w.build()).operations().get(i)).records().get(0).key());
            return;
        }
        fail("missing keyed Produce");
    }
    @Test void groupContinuationEncodesRecoveryAndBindsItsParameters() {
        var move=DefinitionEncoder.definition(Catalogue.instantiate("consumer.membership-errors-then-move","3",Map.of("topic","bound-topic","group","bound-group")));
        var recovery=move.getAssertionsList().stream().filter(RemoteProto.ScenarioAssertion::hasGroupRecovery).findFirst().orElseThrow().getGroupRecovery();
        assertEquals("initial",recovery.getBefore());
        assertEquals("rejoined-state",recovery.getAfter());
        assertEquals(1,recovery.getMinimumMembers());
        assertEquals(1,recovery.getAssignedCount());
        var altered=move.toBuilder();
        for(int i=0;i<altered.getAssertionsCount();i++) if(altered.getAssertions(i).hasGroupRecovery()) altered.getAssertionsBuilder(i).getGroupRecoveryBuilder().setMinimumMembers(2);
        assertNotEquals(Fingerprint.ofDefinition(move),Fingerprint.ofDefinition(altered.build()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(move,true));
    }
    @Test void scopedCommitResponseWindowsAreDigestBoundAndRequireGroup() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("consumer.commit-unavailable-isolation","2",Map.of("topic","t","group","g")));
        var altered=d.toBuilder();
        for(int i=0;i<d.getAssertionsCount();i++) if(d.getAssertions(i).hasPartitionResponseWindow()) {
            assertEquals("g",d.getAssertions(i).getPartitionResponseWindow().getGroup());
            altered.getAssertionsBuilder(i).getPartitionResponseWindowBuilder().setGroup("other");
        }
        assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(altered.build()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
    }
    @Test void metadataExpectationAndWithdrawalAreDigestBound() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("metadata.election-window","3",Map.of()));
        // what an exact Metadata answer must show is the definition's statement of it, bound into the digest; a statement that names no error is refused
        var changedAnswer=d.toBuilder(); boolean answered=false;
        for(int i=0;i<changedAnswer.getAssertionsCount() && !answered;i++) if(changedAnswer.getAssertions(i).hasActionAnswer()) {
            var answers=changedAnswer.getAssertionsBuilder(i).getActionAnswerBuilder();
            for(int k=0;k<answers.getAnswersCount() && !answered;k++) if(answers.getAnswers(k).hasMetadata() && answers.getAnswers(k).getMetadata().getPartitionsCount()>0) {
                answered=true;
                answers.getAnswersBuilder(k).getMetadataBuilder().getPartitionsBuilder(0).setLeader(7);
                assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(changedAnswer.build()));
                answers.getAnswersBuilder(k).getMetadataBuilder().getPartitionsBuilder(0).clearErrorCode();
                assertThrows(IllegalArgumentException.class,()->studio.goodlabs.kafka.kestrel.definition.internal.AssertionWireCodec.actionAnswerOracle(changedAnswer.getAssertions(0).getActionAnswer()));
            }
        }
        assertTrue(answered);
        var changed=d.toBuilder();
        for(int i=0;i<changed.getStepsCount();i++) if(changed.getSteps(i).hasDisarmFault()) {
            changed.getStepsBuilder(i).getDisarmFaultBuilder().setRuleId("another-rule");
            assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(changed.build()));
            return;
        }
        fail("missing disarm step");
    }
    @Test void nativeProducerSettingsTargetsAndClosedWindowAreDigestBound() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("produce.delivery-timeout-outage","2",Map.of()));
        var actor=d.getWorkload().getActorPlan().toBuilder();
        actor.getActorsBuilder(0).getProducerProfileBuilder().setDeliveryMillis(5000);
        assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(actor)).build()));
        var multi=DefinitionEncoder.definition(Catalogue.instantiate("produce.two-topic-leader-move","2",Map.of()));
        var plan=multi.getWorkload().getActorPlan().toBuilder();
        for(int i=0;i<plan.getActionsCount();i++) if(plan.getActions(i).hasProduceAttempt()) {
            plan.getActionsBuilder(i).getProduceAttemptBuilder().setTopic("another-topic"); break;
        }
        assertNotEquals(Fingerprint.ofDefinition(multi),Fingerprint.ofDefinition(multi.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(plan)).build()));
        var unknown=DefinitionEncoder.definition(Catalogue.instantiate("produce.spurious-unknown-topic","2",Map.of()));
        var changed=unknown.toBuilder();
        for(int i=0;i<changed.getAssertionsCount();i++) if(changed.getAssertions(i).hasCount()) {
            changed.getAssertionsBuilder(i).getCountBuilder().clearThroughWitness(); break;
        }
        assertNotEquals(Fingerprint.ofDefinition(unknown),Fingerprint.ofDefinition(changed.build()));
    }

    @Test void changedClientObservationObligationChangesDefinitionDigest() {
        var definition=DefinitionEncoder.definition(Catalogue.instantiate("produce.held-head-pipeline","3",Map.of()));
        var actor=definition.getWorkload().getActorPlan().toBuilder();
        for(int i=0;i<actor.getActionsCount();i++) if(actor.getActions(i).hasNoAcks()) {
            actor.getActionsBuilder(i).getNoAcksBuilder().setTimeoutMillis(3000);
        }
        assertNotEquals(Fingerprint.ofDefinition(definition),Fingerprint.ofDefinition(definition.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(actor)).build()));
    }
    @Test void transactionalEndIntentMustBeExplicitAndDigestBound() {
        var definition=DefinitionEncoder.definition(Catalogue.instantiate("transaction.end-abort-response-loss","4",Map.of()));
        var actor=definition.getWorkload().getActorPlan().toBuilder();
        for(int i=0;i<actor.getActionsCount();i++) if(actor.getActions(i).hasEndTransaction()) {
            actor.getActionsBuilder(i).getEndTransactionBuilder().setCommit(true);
            assertNotEquals(Fingerprint.ofDefinition(definition),Fingerprint.ofDefinition(definition.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(actor)).build()));
            actor.getActionsBuilder(i).getEndTransactionBuilder().clearCommit();
            assertThrows(IllegalArgumentException.class,()->ActorWorkloadCodec.decode(actor.build()));
            return;
        }
        fail("missing transaction end action");
    }
    @Test void countedFaultLifetimeSurvivesCatalogueEncoding() {
        var definition=DefinitionEncoder.definition(Catalogue.instantiate("transaction.concurrent-transactions-retry","4",Map.of()));
        int armed=0;
        for(var step:definition.getStepsList()) if(step.hasArm()) {
            armed++;
            var selector=step.getArm().getRule().getSelector();
            assertTrue(selector.hasOccurrenceTimes(),"a counted rule must carry its lifetime");
            assertEquals(3,selector.getOccurrenceTimes());
        }
        assertEquals(1,armed);
    }
    @Test void occurrenceScopeStartAndLifetimeSurviveEverySupportedEncoding() {
        for(var scope:studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope.values()) for(int times:new int[]{1,3,-1}) {
            var occurrence=new studio.goodlabs.kafka.kestrel.domain.fault.Occurrence(2,scope,times);
            var rule=new studio.goodlabs.kafka.kestrel.domain.fault.FaultRule(new studio.goodlabs.kafka.kestrel.domain.fault.RuleId("lifetime"),
                    studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector.of(studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey.of(0),"t",0,occurrence),
                    studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY,
                    new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.DisconnectConnection());
            var selector=DefinitionEncoder.step(new studio.goodlabs.kafka.kestrel.domain.scenario.Step.Inject(rule)).getArm().getRule().getSelector();
            assertEquals(2,selector.getOccurrence());
            assertEquals("OCCURRENCE_SCOPE_"+scope.name(),selector.getScope().name());
            assertEquals(times,times==1&&!selector.hasOccurrenceTimes()?1:selector.getOccurrenceTimes());
        }
    }
    /** The request is the action; what it must answer is the definition's assertion (#525, S21): the assertion moves the identity, and a definition without it is refused. */
    @Test void exactWireExpectationIsTheAssertionsAndFingerprintBound() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("produce.after-append-replica-shortfall","5",Map.of()));
        int at=-1;for(int i=0;i<d.getAssertionsCount();i++) if(d.getAssertions(i).hasActorWire()) at=i;
        assertTrue(at>=0,"the definition states what the exact Produce must answer");
        var changed=d.toBuilder();
        changed.getAssertionsBuilder(at).getActorWireBuilder().getResponsesBuilder(0).setErrorCodes(0,changed.getAssertions(at).getActorWire().getResponses(0).getErrorCodes(0)+1);
        assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(changed.build()));
        var without=d.toBuilder().removeAssertions(at).build();
        assertThrows(RuntimeException.class,()->RemoteScenarios.toPlan(without,true));
    }
    @Test void unknownActionAndWrongCheckpointFailClosed() {
        var definition=DefinitionEncoder.definition(Catalogue.instantiate("produce.held-head-pipeline","3",Map.of()));
        assertThrows(IllegalArgumentException.class,()->ActorWorkloadCodec.decode(definition.getWorkload().getActorPlan().toBuilder().addActions(RemoteProto.ActorAction.getDefaultInstance()).build()));
        var actor=definition.getWorkload().getActorPlan().toBuilder();
        for(int i=0;i<actor.getActionsCount();i++) if(actor.getActions(i).hasCheckpoint()) {actor.getActionsBuilder(i).getCheckpointBuilder().setName("different");break;}
        assertThrows(RuntimeException.class,()->RemoteScenarios.toPlan(definition.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(actor)).build(),true));
    }
    @Test void groupWireErrorExpectationAndDiscoveryWitnessAreRequired() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("consumer.coordinator-move-join","5",Map.of()));
        var actor=d.getWorkload().getActorPlan().toBuilder();
        for(int i=0;i<actor.getActionsCount();i++) if(actor.getActions(i).hasGroupExchange()) {
            var a=actor.getActionsBuilder(i).getGroupExchangeBuilder();
            a.clearCoordinatorWitness();
            assertThrows(IllegalArgumentException.class,()->ActorWorkloadCodec.decode(actor.build()));
            a.setCoordinatorWitness("start");
            ActorWorkloadCodec.decode(actor.build());return;
        }
        fail("missing group exchange");
    }
    @Test void partitionReadVersionAndCodecAreDigestBoundAndTopicConfigSurvivesEncoding() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("fetch.fenced-epoch-relay","5",Map.of()));
        var a=d.getWorkload().getActorPlan().toBuilder();
        boolean seen=false;
        for(int i=0;i<a.getActionsCount();i++) if(a.getActions(i).hasWirePartitionRead()) {
            seen=true;a.getActionsBuilder(i).getWirePartitionReadBuilder().setVersion(11);
            assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(a)).build()));
            a.getActionsBuilder(i).getWirePartitionReadBuilder().setVersion(13);
            assertThrows(IllegalArgumentException.class,()->ActorWorkloadCodec.decode(a.build()));break;
        }
        assertTrue(seen);
        var c=DefinitionEncoder.definition(Catalogue.instantiate("produce.compressed-leader-roll-gzip","3",Map.of()));
        var ca=c.getWorkload().getActorPlan().toBuilder();ca.getActorsBuilder(0).setCompression(2);
        assertNotEquals(Fingerprint.ofDefinition(c),Fingerprint.ofDefinition(c.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(ca)).build()));
        var oversized=DefinitionEncoder.definition(Catalogue.instantiate("produce.oversized-terminal","4",Map.of()));
        assertEquals("2000",oversized.getCluster().getTopics(0).getConfigsMap().get("max.message.bytes"));
    }
    @Test void externalSlotsAndStaticProfileAreFingerprintBound() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("consumer.static-member-intervention","3",Map.of()));
        var a=d.getWorkload().getActorPlan().toBuilder();
        a.clearInterventionCheckpoints();
        assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(a)).build()));
        a.addInterventionCheckpoints("missing");
        assertThrows(IllegalArgumentException.class,()->ActorWorkloadCodec.decode(a.build()));
        a.clearInterventionCheckpoints().addInterventionCheckpoints("external");
        for(int i=0;i<a.getActorsCount();i++) if(!a.getActors(i).getInstanceId().isEmpty()) {
            a.getActorsBuilder(i).setHeartbeatMillis(1000);
            assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(a)).build()));
            a.getActorsBuilder(i).setHeartbeatMillis(15000);
            assertThrows(IllegalArgumentException.class,()->ActorWorkloadCodec.decode(a.build()));return;
        }
        fail("missing static actor");
    }
    @Test void directConsumerOffsetsResetAndErrorsAreDigestBound() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("fetch.retention-reset-policy","4",Map.of()));
        var a=d.getWorkload().getActorPlan().toBuilder();
        boolean opened=false, polled=false, listed=false;
        for(int i=0;i<a.getActionsCount();i++) {
            if(a.getActions(i).hasOpenDirectConsumer() && !opened) {
                opened=true;
                var op=a.getActionsBuilder(i).getOpenDirectConsumerBuilder();
                op.setReset(RemoteProto.DirectResetPolicy.DIRECT_RESET_POLICY_NONE);
                assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(d.toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setActorPlan(a)).build()));
                op.getPartitionsBuilder(0).clearOffset();
                assertThrows(IllegalArgumentException.class,()->ActorWorkloadCodec.decode(a.build()));
                op.getPartitionsBuilder(0).setOffset(0);
            }
            if(a.getActions(i).hasPollRecords() && !polled) {
                polled=true;
                var op=a.getActionsBuilder(i).getPollRecordsBuilder();
                op.clearExpectedError();
                assertThrows(IllegalArgumentException.class,()->ActorWorkloadCodec.decode(a.build()));
                op.setExpectedError(0);
                op.getRecordsBuilder(0).clearOffset();
                assertThrows(IllegalArgumentException.class,()->ActorWorkloadCodec.decode(a.build()));
                op.getRecordsBuilder(0).setOffset(6);
            }
            if(a.getActions(i).hasWireListOffset() && !listed) {
                listed=true;
                // the request alone is the action: the offset it must answer is the definition's assertion (#525, S21)
                var op=a.getActionsBuilder(i).getWireListOffsetBuilder();
                op.clearTimestamp();
                assertThrows(IllegalArgumentException.class,()->ActorWorkloadCodec.decode(a.build()));
            }
        }
        assertTrue(opened && polled && listed);
    }
    @Test void retentionMutationAndHoldSurviveEncoding() {
        var d=DefinitionEncoder.definition(Catalogue.instantiate("fetch.retention-mid-read","4",Map.of()));
        assertTrue(d.getStepsList().stream().anyMatch(s->s.hasMutateDuringWorkload() && s.getMutateDuringWorkload().getAdvanceLogStart().getOffset()==15));
        assertTrue(d.getStepsList().stream().anyMatch(s->s.hasArm() && s.getArm().getRule().getAction().hasHoldRequest() && s.getArm().getRule().getSelector().getOccurrence()==6));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
    }
}
