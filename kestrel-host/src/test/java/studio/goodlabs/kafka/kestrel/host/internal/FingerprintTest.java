// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** Request equality is semantic and unambiguous: two different requests never share a fingerprint. */
class FingerprintTest {

    private static RemoteProto.CreateSessionRequest.Builder base() {
        return RemoteProto.CreateSessionRequest.newBuilder()
                .setBackend("b")
                .setSpecification(RemoteProto.ClusterSpec.newBuilder().setBrokers(1)
                        .setKafkaRelease(RemoteProto.KafkaRelease.newBuilder().setMajor(3).setMinor(7)))
                .setSessionCredentialVerifier(RemoteProto.CredentialVerifier.newBuilder()
                        .setAlgorithm("sha-256").setDigest(ByteString.copyFrom(new byte[32])));
    }

    private static String options(Map<String, String> options) {
        return Fingerprint.ofCreate(base().putAllBackendOptions(options).build());
    }

    @Test
    void equalRequestsAreEqualWhateverTheMapOrder() {
        Map<String, String> one = new java.util.LinkedHashMap<>();
        one.put("a", "1");
        one.put("b", "2");
        Map<String, String> other = new java.util.LinkedHashMap<>();
        other.put("b", "2");
        other.put("a", "1");
        assertThat(options(one)).isEqualTo(options(other));
    }

    @Test
    void mapEntriesThatConcatenateAlikeAreDistinct() {
        assertThat(options(Map.of("a", "b,c=d"))).isNotEqualTo(options(Map.of("a", "b", "c", "d")));
        assertThat(options(Map.of("a=b", "c"))).isNotEqualTo(options(Map.of("a", "b=c")));
        assertThat(options(Map.of("a", "b}"))).isNotEqualTo(options(Map.of("a", "b")));
    }

    @Test
    void topicsAndTheirConfigsAreUnambiguous() {
        RemoteProto.CreateSessionRequest.Builder one = base();
        one.getSpecificationBuilder().addTopics(RemoteProto.TopicSpec.newBuilder().setName("t#1").setPartitions(1));
        RemoteProto.CreateSessionRequest.Builder other = base();
        other.getSpecificationBuilder().addTopics(RemoteProto.TopicSpec.newBuilder().setName("t").setPartitions(1))
                .addTopics(RemoteProto.TopicSpec.newBuilder().setName("1").setPartitions(1));
        assertThat(Fingerprint.ofCreate(one.build())).isNotEqualTo(Fingerprint.ofCreate(other.build()));
    }

    @Test
    void declaredCapabilitiesAreUnambiguous() {
        assertThat(Fingerprint.ofCreate(base().addDeclaredCapabilityIds("a,b").build()))
                .isNotEqualTo(Fingerprint.ofCreate(base().addDeclaredCapabilityIds("a").addDeclaredCapabilityIds("b").build()));
    }
    @Test void catalogueAssertionParametersAffectDefinitionIdentity() {
        var base = RemoteProto.ScenarioDefinition.newBuilder().setName("digest-test").setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setNone(com.google.protobuf.Empty.getDefaultInstance()));
        var traffic = RemoteProto.GroupTrafficAssertion.newBuilder().setGroup("g");
        var membership = RemoteProto.GroupMembersInvariant.newBuilder().setGroup("g").setCount(1).setRelation(RemoteProto.MembershipRelation.MEMBERSHIP_RELATION_ANY);
        var log = RemoteProto.LogValuesAssertion.newBuilder().addRequired("a");
        var protocol = RemoteProto.TransactionProtocolAssertion.newBuilder().setCommit(true);
        var topology = RemoteProto.TopologyRecoveryAssertion.newBuilder().setBeforeWitness("before");
        assertDifferent(base, RemoteProto.ScenarioAssertion.newBuilder().setGroupTraffic(traffic).build(), RemoteProto.ScenarioAssertion.newBuilder().setGroupTraffic(traffic.setGroup("other")).build());
        assertDifferent(base, RemoteProto.ScenarioAssertion.newBuilder().setStateInvariant(RemoteProto.StateInvariantAssertion.newBuilder().setName("members").addInvariants(RemoteProto.StateInvariantSpec.newBuilder().setGroupMembers(membership))).build(), RemoteProto.ScenarioAssertion.newBuilder().setStateInvariant(RemoteProto.StateInvariantAssertion.newBuilder().setName("members").addInvariants(RemoteProto.StateInvariantSpec.newBuilder().setGroupMembers(membership.setCount(2)))).build());
        assertDifferent(base, RemoteProto.ScenarioAssertion.newBuilder().setLogValues(log).build(), RemoteProto.ScenarioAssertion.newBuilder().setLogValues(log.addRequired("b")).build());
        assertDifferent(base, RemoteProto.ScenarioAssertion.newBuilder().setTransactionProtocol(protocol).build(), RemoteProto.ScenarioAssertion.newBuilder().setTransactionProtocol(protocol.setCommit(false)).build());
        assertDifferent(base, RemoteProto.ScenarioAssertion.newBuilder().setTopologyRecovery(topology).build(), RemoteProto.ScenarioAssertion.newBuilder().setTopologyRecovery(topology.setBeforeWitness("other")).build());
    }
    private static void assertDifferent(RemoteProto.ScenarioDefinition.Builder base, RemoteProto.ScenarioAssertion a, RemoteProto.ScenarioAssertion b) {
        assertThat(Fingerprint.ofDefinition(base.clone().addAssertions(a).build()))
                .isNotEqualTo(Fingerprint.ofDefinition(base.clone().addAssertions(b).build()));
    }
}
