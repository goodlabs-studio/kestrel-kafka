// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorObligations;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * The executable coverage inventory. The table in {@code docs/development/workload-execution-coverage.md} is derived from
 * the executor's own admission, never written by hand, and this check fails when they differ. Admission here is "the
 * executor will run it"; that every admitted plan then passes against a real backend is the separate acceptance gate
 * (`KafkaActorExecutorTest`, which runs exactly the admitted set). No pure check can show behavioural qualification.
 */
final class NativeActorCoverageCases {
    static final String BEGIN = "<!-- BEGIN GENERATED COVERAGE -->";
    static final String END = "<!-- END GENERATED COVERAGE -->";
    private static final Path DOC = Path.of("..", "..", "docs", "development", "workload-execution-coverage.md");

    static String table() {
        var target = ExecutionTarget.of("kfake");
        var plans = Catalogue.list().stream().filter(e -> e.actorWorkload().isPresent())
                .sorted(Comparator.comparing(Catalogue.Entry::id)).toList();
        var rows = new StringBuilder();
        int executable = 0;
        for (var e : plans) {
            var blockers = NativeActorSupport.blockers(e.definition(), target);
            if (blockers.isEmpty()) executable++;
            var kinds = ActorObligations.of(e.actorWorkload().orElseThrow()).stream().map(Enum::name).sorted().collect(Collectors.joining(", "));
            rows.append("| `").append(e.id()).append("` | ").append(kinds).append(" | ")
                .append(blockers.isEmpty() ? "executable" : "refused").append(" | ")
                .append(blockers.isEmpty() ? "" : String.join("; ", blockers).replace("|", "/")).append(" |\n");
        }
        return BEGIN + "\n\n" + plans.size() + " default actor plans: **" + executable + " executable** by the Java native executor, "
                + (plans.size() - executable) + " refused.\n\n| Plan | Obligations | Java native executor | Reasons refused |\n|---|---|---|---|\n"
                + rows + "\n" + END;
    }

    static void inventoryIsCurrent() throws IOException {
        var current = table();
        // A Windows checkout may use CRLF; the generated block is always LF.
        var text = Files.readString(DOC, StandardCharsets.UTF_8).replace("\r\n", "\n");
        int from = text.indexOf(BEGIN), to = text.indexOf(END);
        if (from < 0 || to < from) throw new AssertionError("coverage document lacks its generated block");
        var committed = text.substring(from, to + END.length());
        if (System.getenv("KESTREL_WRITE_COVERAGE") != null && !committed.equals(current)) {
            Files.writeString(DOC, text.substring(0, from) + current + text.substring(to + END.length()), StandardCharsets.UTF_8);
            return;
        }
        if (!committed.equals(current))
            throw new AssertionError("docs/development/workload-execution-coverage.md is stale; regenerate it with KESTREL_WRITE_COVERAGE=1 "
                    + "./gradlew :kestrel-adapters:kafka-actors:test --tests '*NativeActorCoverageTest*'");
    }

    /** The admitted set, for the real-backend gate to run in full. */
    static List<String> executable() {
        var target = ExecutionTarget.of("kfake");
        return Catalogue.list().stream().filter(e -> e.actorWorkload().isPresent())
                .filter(e -> NativeActorSupport.blockers(e.definition(), target).isEmpty()).map(Catalogue.Entry::id).sorted().toList();
    }
}
