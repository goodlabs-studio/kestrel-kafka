// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import org.junit.jupiter.api.Tag;

/**
 * The fixed regression baseline of definition digests (consolidation design 5.4, constraint C4): the digest of the ENTIRE
 * definition of every registered catalogue revision and of a set of fixed hand-built definitions, as the encoder that existed
 * on the base commit serialised and hashed it, checked in as {@code golden/definition-digests.golden}.
 *
 * <p>A digest is a published identity (a run's provenance names it). This test compares what the code computes now with that file and fails
 * on ANY difference: a changed digest, a registered revision with no line, or a line with no registration. It never writes the file, and no code
 * path of the build regenerates it. It is a regression control: an unexpected difference is a defect. A difference that is an intentional,
 * documented change of a definition within the approved API redesign (owner approval of 2026-12-12) is recorded by a targeted edit of exactly the
 * affected lines, with a deterministic canonical encoding, the intended obligations preserved and the Java and remote forms verified to agree;
 * a new revision or fixture APPENDS the line this test prints. See docs/development/runbook.md, "Definition digest baseline".
 */
@Tag("slice:S2")
class DefinitionDigestGoldenTest {

    private static final String RESOURCE = "/golden/definition-digests.golden";

    /** Every registered catalogue revision at its defaults, then the fixed hand-built definitions; a line per key. */
    static Map<String, String> current() {
        Map<String, String> digests = new LinkedHashMap<>();
        for (Catalogue.Entry entry : Catalogue.list()) {
            digests.put("catalogue " + entry.id() + " " + entry.revision(), Fingerprint.ofDefinition(DefinitionEncoder.definition(entry)));
        }
        handBuilt().forEach((name, definition) -> digests.put("hand-built " + name, Fingerprint.ofDefinition(definition)));
        return digests;
    }

    /** Fixed definitions of generated ids that touch fields a catalogue entry may not: they are part of the baseline and never edited. */
    static Map<String, RemoteProto.ScenarioDefinition> handBuilt() {
        Map<String, RemoteProto.ScenarioDefinition> all = new LinkedHashMap<>();
        var empty = RemoteProto.ScenarioDefinition.newBuilder().setSchemaVersion(1).setName("golden-empty").setRevision("1")
                .setWorkload(RemoteProto.WorkloadContract.newBuilder().setNone(com.google.protobuf.Empty.getDefaultInstance()));
        all.put("empty", empty.build());
        all.put("external-workload", empty.clone().setName("golden-external").setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setUntyped(com.google.protobuf.Empty.getDefaultInstance())).setDeadlineMillis(30_000).build());
        all.put("cluster", empty.clone().setName("golden-cluster")
                .setCluster(RemoteProto.ClusterSpec.newBuilder().setBrokers(3)
                        .setKafkaRelease(RemoteProto.KafkaRelease.newBuilder().setMajor(3).setMinor(7))
                        .putBrokerSettings("min.insync.replicas", "2")
                        .addTopics(RemoteProto.TopicSpec.newBuilder().setName("t").setPartitions(4).putConfigs("retention.ms", "1000"))
                        .setTopicAutoCreation(RemoteProto.TopicAutoCreation.newBuilder().setEnabled(true).setPartitions(2)))
                .addStatedCapabilityIds("b").addStatedCapabilityIds("a")
                .putArguments("records", "3").build());
        var traffic = RemoteProto.GroupTrafficAssertion.newBuilder().setGroup("g");
        var membership = RemoteProto.GroupMembersInvariant.newBuilder().setGroup("g").setCount(1).setRelation(RemoteProto.MembershipRelation.MEMBERSHIP_RELATION_ANY);
        var log = RemoteProto.LogValuesAssertion.newBuilder().addRequired("a");
        var protocol = RemoteProto.TransactionProtocolAssertion.newBuilder().setCommit(true);
        var topology = RemoteProto.TopologyRecoveryAssertion.newBuilder().setBeforeWitness("before");
        all.put("assertions", empty.clone().setName("golden-assertions")
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setGroupTraffic(traffic))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setStateInvariant(RemoteProto.StateInvariantAssertion.newBuilder().setName("members").addInvariants(RemoteProto.StateInvariantSpec.newBuilder().setGroupMembers(membership))))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setLogValues(log))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setTransactionProtocol(protocol))
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setTopologyRecovery(topology)).build());
        return all;
    }

    /** The lines of a golden file, in file order; a comment line starts with a hash. */
    static Map<String, String> parse(String text) {
        Map<String, String> lines = new LinkedHashMap<>();
        for (String line : text.split("\n")) {
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            int cut = line.lastIndexOf(' ');
            if (cut < 0 || lines.put(line.substring(0, cut), line.substring(cut + 1).trim()) != null) {
                throw new IllegalStateException("not a golden line, or a repeated key: " + line);
            }
        }
        return lines;
    }

    /** What differs between the baseline and the computed digests; empty when they are identical. */
    static List<String> differences(Map<String, String> golden, Map<String, String> computed) {
        List<String> problems = new ArrayList<>();
        golden.forEach((key, digest) -> {
            String now = computed.get(key);
            if (now == null) {
                problems.add("the baseline has a line for an unregistered definition: " + key);
            } else if (!now.equals(digest)) {
                problems.add("the digest of " + key + " changed: baseline " + digest + ", now " + now
                        + " (an existing line never changes without an owner-approved justification)");
            }
        });
        computed.forEach((key, now) -> {
            if (!golden.containsKey(key)) {
                problems.add("no baseline line for " + key + "; append exactly: " + key + " " + now);
            }
        });
        return problems;
    }

    private static String golden() throws IOException {
        try (InputStream in = DefinitionDigestGoldenTest.class.getResourceAsStream(RESOURCE)) {
            assertThat(in).as("the checked-in baseline " + RESOURCE).isNotNull();
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    void everyRegisteredDefinitionKeepsTheDigestTheBaselineRecords() throws IOException {
        assertThat(differences(parse(golden()), current())).isEmpty();
    }

    @Test
    void theBaselineCoversEveryCatalogueRevisionAndEveryFixture() throws IOException {
        Map<String, String> golden = parse(golden());
        assertThat(golden.keySet()).containsAll(current().keySet());
        assertThat(golden).hasSize(Catalogue.list().size() + handBuilt().size());
        assertThat(golden.values()).allMatch(digest -> digest.matches("[0-9a-f]{64}"));
    }

    @Test
    void controlAChangedDigestInTheBaselineIsDetected() throws IOException {
        Map<String, String> tampered = new LinkedHashMap<>(parse(golden()));
        String key = tampered.keySet().iterator().next();
        String digest = tampered.get(key);
        tampered.put(key, (digest.charAt(0) == '0' ? '1' : '0') + digest.substring(1));
        assertThat(differences(tampered, current())).hasSize(1).first().asString().contains("changed").contains(key);
    }

    @Test
    void controlAOneFieldChangeOfADefinitionChangesItsDigestAgainstTheBaseline() throws IOException {
        Map<String, String> golden = parse(golden());
        var changed = handBuilt().get("cluster").toBuilder().setDeadlineMillis(1).build();
        assertThat(Fingerprint.ofDefinition(changed)).isNotEqualTo(golden.get("hand-built cluster"));
        var changedFlag = handBuilt().get("assertions").toBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setUntyped(com.google.protobuf.Empty.getDefaultInstance())).build();
        assertThat(Fingerprint.ofDefinition(changedFlag)).isNotEqualTo(golden.get("hand-built assertions"));
    }

    @Test
    void controlAMissingAndAnExtraLineAreDetected() throws IOException {
        Map<String, String> golden = parse(golden());
        Map<String, String> missing = new LinkedHashMap<>(golden);
        String key = missing.keySet().iterator().next();
        missing.remove(key);
        assertThat(differences(missing, current())).hasSize(1).first().asString().contains("no baseline line for " + key);
        Map<String, String> extra = new LinkedHashMap<>(golden);
        extra.put("catalogue not.registered 1", "0".repeat(64));
        assertThat(differences(extra, current())).hasSize(1).first().asString().contains("unregistered");
    }
}
