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
}
