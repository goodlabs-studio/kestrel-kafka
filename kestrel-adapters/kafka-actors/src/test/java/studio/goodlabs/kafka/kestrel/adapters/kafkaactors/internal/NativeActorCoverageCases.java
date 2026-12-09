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
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.regex.Pattern;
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

    /** Every refusal reason must map to the issue that tracks it; first match wins, so the specific rules come first. */
    private static final List<Map.Entry<Pattern, Integer>> TRACKING = List.of(
            rule("native CreateTopics against kfake|native CreateTopics, which fails against kfake", 379),
            rule("GROUP_ID_NOT_FOUND by kfake", 410),
            rule("SUBSCRIBED_CONSUMER|OpenSubscription|PollTopicRecords|StartPollWindow|JoinPollWindow", 359),
            rule("EXTERNAL_NATIVE|ExternalOpen|ExternalSend|ExternalFinish|ProbeApiVersions", 360),
            rule("external interventions|static group membership", 361),
            rule("initTransactions|implicit enrolment|topic ID|FENCED_LEADER_EPOCH|heartbeat cadence|group expiry|delivery.timeout.ms", 362),
            rule("producer profile|minimum metadata refresh|first read that ends in EOF|explicit idempotent delivery", 372),
            rule("must not auto-create the topic|counts unknown-topic retries|explicit discovery delivery", 378),
            rule("ProduceAttempt", 373),
            rule("PollRecords|PollNative|tolerated consumer", 374),
            rule("WireBatchProduce|WireAcksProduce|WireThrottleProbe|WireMetadata|WirePartitionRead|WireInitProducerId|NativeTimedProduce|MetadataPipeline"
                    + "|OpenRawProducer|StartRawProduce|AwaitRawProduce|CheckRawConnection|EstablishRouting|ProtocolProbePair|ScopedTopicExchange"
                    + "|MemberRequest|AwaitMemberRequest|exact controller|bounded group recovery", 375),
            rule("GROUP_TRANSACTION|SeedRecord|ProcessOne|StageTransactionalOffset|StableOffsetFetch|FinalizedFeature|ResolveTransaction"
                    + "|SettleTransaction|RecoverTransaction|StartTransactionInit|AwaitTransactionInit|ProbeSupersededTransaction|ObserveProducerIdentity", 376),
            rule("LookupCoordinator|InitAtCoordinator|BindGroupCoordinator|BatchOffsetFetch|OffsetRequest|ShareCoordinatorLookup|ControllerExchange", 377),
            rule("OpenDiscovery|AwaitDiscovery|OpenDirectConsumer|OpenKeyedProducer|ProduceKeyed|PollProduced|OpenGroupConsumer|MANUAL_GROUP_CONSUMER"
                    + "|OpenAbandonablePoll|ResetAbandonablePoll|CaptureLeaderEpoch|EpochEndOffset|ReadTopics|CommitRecord|AwaitDirectFetch|action: Produce$", 378));

    private static Map.Entry<Pattern, Integer> rule(String regex, int issue) { return Map.entry(Pattern.compile(regex), issue); }

    /** The issues tracking a plan's refusal; fails when a reason has no tracking issue, so no refusal is untracked. */
    static List<Integer> tracking(String plan, List<String> reasons) {
        var issues = new LinkedHashSet<Integer>();
        for (var reason : reasons) {
            var hit = TRACKING.stream().filter(r -> r.getKey().matcher(reason).find()).findFirst();
            if (hit.isEmpty()) throw new AssertionError("refusal of " + plan + " has no tracking issue: " + reason);
            issues.add(hit.get().getValue());
        }
        return new ArrayList<>(issues);
    }

    static String table() {
        var target = ExecutionTarget.of("kfake");
        var plans = Catalogue.list().stream().filter(e -> e.actorWorkload().isPresent())
                .sorted(Comparator.comparing(Catalogue.Entry::id)).toList();
        var rows = new StringBuilder();
        int executable = 0;
        var combinations = new TreeMap<String, Integer>();
        var perKind = new TreeMap<String, Integer>();
        for (var e : plans) {
            var blockers = NativeActorSupport.blockers(e.definition(), target);
            if (blockers.isEmpty()) executable++;
            else {
                var kinds = new TreeSet<String>();
                for (var reason : blockers) kinds.add(reason.substring(1, reason.indexOf(']')));
                kinds.forEach(k -> perKind.merge(k, 1, Integer::sum));
                combinations.merge(String.join(" + ", kinds), 1, Integer::sum);
            }
            var kinds = ActorObligations.of(e.actorWorkload().orElseThrow()).stream().map(Enum::name).sorted().collect(Collectors.joining(", "));
            rows.append("| `").append(e.id()).append("` | ").append(kinds).append(" | ")
                .append(blockers.isEmpty() ? "executable" : "refused").append(" | ")
                .append(blockers.isEmpty() ? "" : String.join("; ", blockers).replace("|", "/")).append(" | ")
                .append(blockers.isEmpty() ? "" : tracking(e.id(), blockers).stream().map(i -> "#" + i).collect(Collectors.joining(", "))).append(" |\n");
        }
        return BEGIN + "\n\n" + plans.size() + " default actor plans: **" + executable + " executable** by the Java native executor, "
                + (plans.size() - executable) + " refused.\n\n| Plan | Obligations | Java native executor | Reasons refused | Tracked in |\n|---|---|---|---|---|\n"
                + rows + "\n" + breakdown(plans.size() - executable, perKind, combinations) + "\n" + END;
    }

    /** The refusal kinds counted from the same admission, never maintained by hand: plans carrying each kind, and the exact combinations. */
    private static String breakdown(int refused, Map<String, Integer> perKind, Map<String, Integer> combinations) {
        var out = new StringBuilder("### Refusal breakdown\n\nPlans carrying each kind (a plan can carry several, so these overlap):\n\n| Kind | Plans |\n|---|---|\n");
        perKind.forEach((k, n) -> out.append("| ").append(k).append(" | ").append(n).append(" |\n"));
        out.append("\nExact combinations of kinds (no double counting, total ").append(refused).append("):\n\n| Kinds | Plans |\n|---|---|\n");
        combinations.entrySet().stream().sorted(Map.Entry.<String, Integer>comparingByValue().reversed().thenComparing(Map.Entry.comparingByKey()))
                .forEach(en -> out.append("| ").append(en.getKey()).append(" | ").append(en.getValue()).append(" |\n"));
        return out.toString();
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
