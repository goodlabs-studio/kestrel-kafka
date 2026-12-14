// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Which versions of a protocol exist, and which of them a target supports, is the target's to say (algebra F6; #525 S20): an action states the version it sends and
 * holds no list of legal versions, and the negotiation of the run judges it ({@link ExactWireVersions}). A constructor may tie a version to the <b>shape</b> of the
 * request, because the shape is what the version <i>is</i> (a field that exists from a version, the one request a probe is defined as), and that is a statement about the
 * schema and never about a backend. This holds the line: the constructors that do so are the ones classified below, each with the reason that makes it shape, and a new
 * numeric version rule in any other constructor of the action vocabulary fails here until it is classified (as shape, with its reason) or moved to the negotiation
 * boundary (an {@link ExactWireVersions} requirement or a compatibility fact), which is where a statement about what is supported belongs.
 */
class ConstructorVersionRulesTest {
    /** The constructors that tie a version to the shape of the request, with why each is the schema's statement and not a claim about support. */
    private static final Map<String, String> SHAPE = Map.of(
            "WirePartitionRead", "version 13 of Fetch addresses a topic by id: it needs the Metadata exchange that reported the id, an extent and a fetch offset; no other version carries them",
            "LookupCoordinator", "FindCoordinator names one key up to v3 and a batch of keys from v4 (the key type is a field of both), and the retry exists only for the single-key request; the two versions are the two request shapes the action has fields for",
            "WireThrottleProbe", "the probe is defined as one exact request (Produce v7, or Fetch or Metadata v12) whose throttle field it reads; the version is the identity of the probe",
            "TopicAdmin", "an exact administration exchange sends the one version of each admin kind its request is built for (CreateTopics v7, DeleteTopics v6, CreatePartitions v3, IncrementalAlterConfigs v1, DescribeConfigs v4); native routing states none",
            "TransactionExchange", "the explicit version is v1 of the two transaction requests (InitProducerID, EndTxn) whose fields the exchange carries; the derived default is the client's own");

    /** A numeric rule on a version (anything but the bounds of an int16, which are not about any protocol), or the exact version a kind of request is built for. */
    private static final Pattern RULE = Pattern.compile("\\bversion\\w*(\\(\\))?(\\.getAsInt\\(\\))?\\s*(==|!=|<=|>=|<|>)\\s*[1-9]\\d*|getAsInt\\(\\)\\s*!=\\s*switch");
    private static final Pattern RECORD = Pattern.compile("^\\s*(public\\s+)?(sealed\\s+)?record\\s+(\\w+)\\s*\\(");
    private static final Pattern STRING = Pattern.compile("\"(\\\\.|[^\"\\\\])*\"");

    /** The records of the action vocabulary whose body holds a numeric version rule, read from the source because a constructor's body is not visible to reflection. */
    private static Map<String, Integer> constructorsWithVersionRules() throws IOException {
        var source = Path.of("src", "main", "java", "studio", "goodlabs", "kafka", "kestrel", "domain", "scenario", "ActorWorkload.java");
        var found = new TreeMap<String, Integer>();
        String current = null;
        int depth = 0;
        for (var raw : Files.readAllLines(source)) {
            var line = STRING.matcher(raw).replaceAll("\"\"");
            int comment = line.indexOf("//");
            if (comment >= 0) line = line.substring(0, comment);
            var header = RECORD.matcher(line);
            if (current == null && depth == 1 && header.find()) current = header.group(3);
            if (current != null && RULE.matcher(line).find()) found.merge(current, 1, Integer::sum);
            for (char c : line.toCharArray()) {
                if (c == '{') depth++;
                else if (c == '}') depth--;
            }
            if (depth <= 1) current = null;
        }
        return found;
    }

    @Test void exactlyTheClassifiedConstructorsTieAVersionToTheShapeOfTheirRequest() throws IOException {
        assertEquals(new TreeSet<>(SHAPE.keySet()), new TreeSet<>(constructorsWithVersionRules().keySet()),
                "a numeric version rule in a constructor: classify it as shape (with its reason) or move it to the negotiation boundary (ExactWireVersions)");
    }

    @Test void everyClassifiedRuleStatesWhyItIsShapeAndNotSupport() {
        for (var entry : SHAPE.entrySet()) {
            assertFalse(entry.getValue().isBlank(), entry.getKey());
            assertFalse(entry.getValue().toLowerCase().contains("supported by") || entry.getValue().toLowerCase().contains("backend"), entry.getKey() + " is shape, never a claim about a backend");
        }
    }
}
