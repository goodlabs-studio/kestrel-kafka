// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * Records what the specialised oracles judged (#525, S19b), once, before they are replaced: the verdict of the never-observed oracle and of the
 * partition request window oracle on every case of {@link CountEvidenceCases}, what each declares it reads and requires, and every assertion of every
 * catalogue revision that states a partition request window. The recorded files are the fixtures the generalised count is held to.
 */
class CountPredecessorRecorder {

    private static String verdict(EvidenceAssertion oracle, Evidence evidence) {
        try {
            return oracle.evaluate(evidence).passed() ? "PASSED" : "FAILED";
        } catch (AssertionEvidenceException undecided) {
            return "INVALID";
        }
    }

    private static String reads(EvidenceAssertion oracle) {
        return oracle.witnesses().stream().map(r -> r.name() + ":" + r.kind() + ":" + r.minimum()).collect(Collectors.joining(","));
    }

    private static String needs(EvidenceAssertion oracle) {
        return oracle.requires().stream().map(r -> String.valueOf(r.id().value())).sorted().collect(Collectors.joining(","));
    }

    @Test
    void record() throws Exception {
        List<String> verdicts = new ArrayList<>();
        for (var c : CountEvidenceCases.never()) {
            var oracle = new NeverObservedOracle(KafkaApiKey.of(c.api()), c.error() == null ? Optional.empty() : Optional.of(KafkaErrorCode.of(c.error())));
            verdicts.add("never\t" + c.id() + "\t" + verdict(oracle, c.evidence()));
        }
        for (var spec : CountEvidenceCases.NEVER_SPECS) {
            var oracle = new NeverObservedOracle(KafkaApiKey.of(spec[0]), spec[1] == null ? Optional.empty() : Optional.of(KafkaErrorCode.of(spec[1])));
            verdicts.add("never-spec\t" + spec[0] + "\t" + spec[1] + "\t" + reads(oracle) + "\t" + needs(oracle));
        }
        for (var c : CountEvidenceCases.windows()) {
            var oracle = new PartitionRequestWindowOracle(KafkaApiKey.of(c.api()), CountEvidenceCases.T0, "before", "after", c.minimum(), c.maximum());
            verdicts.add("window\t" + c.id() + "\t" + verdict(oracle, c.evidence()));
        }
        for (var spec : CountEvidenceCases.WINDOW_SPECS) {
            var oracle = new PartitionRequestWindowOracle(KafkaApiKey.of(spec[0]), CountEvidenceCases.T0, "before", "after", spec[1], spec[2]);
            verdicts.add("window-spec\t" + spec[0] + "\t" + spec[1] + "\t" + spec[2] + "\t" + reads(oracle) + "\t" + needs(oracle));
        }
        Path out = Path.of("src/test/resources/count-generalisation");
        Files.createDirectories(out);
        Files.writeString(out.resolve("verdicts-before.tsv"), String.join("\n", verdicts) + "\n", StandardCharsets.UTF_8);

        List<String> assertions = new ArrayList<>();
        for (var entry : Catalogue.list()) {
            if (entry.scenario().assertions().stream().noneMatch(PartitionRequestWindowOracle.class::isInstance)) continue;
            int index = 0;
            for (var a : entry.scenario().assertions()) {
                if (a instanceof ActionAnswerOracle) continue;
                var evidence = a instanceof EvidenceAssertion e ? e : null;
                assertions.add(entry.id() + "\t" + entry.revision() + "\t" + (index++) + "\t" + a.name() + "\t"
                        + (evidence == null ? "-" : reads(evidence)) + "\t" + (evidence == null ? "-" : needs(evidence)));
            }
        }
        java.util.Collections.sort(assertions, java.util.Comparator.comparing((String l) -> l.split("\t")[0]).thenComparing(l -> l.split("\t")[1])
                .thenComparingInt(l -> Integer.parseInt(l.split("\t")[2])));
        Files.writeString(out.resolve("catalogue-before.tsv"), String.join("\n", assertions) + "\n", StandardCharsets.UTF_8);
    }
}
