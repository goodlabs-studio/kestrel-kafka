// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * The armed rules and their counts (ADR-0005). A rule counts the requests its selector selects, per scope key, and
 * fires from its {@code nth} occurrence for as many occurrences as its lifetime says. The engine decides nothing
 * about phases or actions: it answers which rules a request matched, so the interposer applies them where it can.
 */
final class RuleEngine {

    /** One armed rule, with the generation of its arming and its counts per scope key. */
    static final class Armed {
        private final FaultRule rule;
        private final long arming;
        private final Map<String, Integer> counts = new HashMap<>();

        Armed(FaultRule rule, long arming) {
            this.rule = rule;
            this.arming = arming;
        }

        FaultRule rule() {
            return rule;
        }

        long arming() {
            return arming;
        }
    }

    /** A rule whose count reached an occurrence it fires for, with the population it was counted in. */
    record Match(Armed armed, String scopeKey) {}

    private final Map<RuleId, Armed> armed = new LinkedHashMap<>();
    private final Map<RuleId, Long> generations = new HashMap<>();

    /** Arms the rule and returns the generation of this arming (1 for the first of the id, then increasing). */
    synchronized long arm(FaultRule rule) {
        return arm(rule, generation -> {});
    }

    /** Publish arming evidence before the rule can match, without consuming a generation on failure. */
    synchronized long arm(FaultRule rule, java.util.function.LongConsumer recordArmed) {
        if (armed.containsKey(rule.id())) {
            throw new BackendError.AlreadyExists("rule " + rule.id().value() + " is already armed");
        }
        long generation = Math.incrementExact(generations.getOrDefault(rule.id(), 0L));
        recordArmed.accept(generation);
        generations.put(rule.id(), generation);
        armed.put(rule.id(), new Armed(rule, generation));
        return generation;
    }

    synchronized boolean disarm(RuleId id) {
        return armed.remove(id) != null;
    }

    synchronized void clear() {
        armed.clear();
    }

    /** The rules the request matched, in the order they were armed. */
    synchronized List<Match> match(RequestDecoder.Decoded request, int brokerId) {
        List<Match> matches = new ArrayList<>();
        if (!request.attributed()) {
            return matches;
        }
        for (Armed candidate : armed.values()) {
            var selector = candidate.rule.selector();
            if (selector.api().value() != request.apiKey()) {
                continue;
            }
            // A rule that acts on a response cannot select a request that has none (a Produce with acks=0): such a request is neither
            // counted nor matched by it, so it never consumes the occurrence the rule was written for.
            if (candidate.rule.phase() == studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_SEND
                    && request.produce().map(p -> p.acks() == 0).orElse(false)) {
                continue;
            }
            List<String> keys = scopeKeys(candidate, request, brokerId);
            for (String key : keys) {
                int count = candidate.counts.merge(key, 1, Integer::sum);
                var occurrence = selector.occurrence();
                boolean fires = count >= occurrence.nth()
                        && (occurrence.isPersistent() || count < occurrence.nth() + occurrence.times());
                if (fires) {
                    matches.add(new Match(candidate, key));
                }
            }
        }
        return matches;
    }

    private static List<String> scopeKeys(Armed candidate, RequestDecoder.Decoded request, int brokerId) {
        var selector = candidate.rule.selector();
        OccurrenceScope scope = selector.occurrence().scope();
        if (selector.topic().isPresent()) {
            // A topic or partition predicate is decidable only for a Produce this engine decoded; any other request does not match.
            if (request.produce().isEmpty()) {
                return List.of();
            }
            List<String> keys = new ArrayList<>();
            for (PartitionReference partition : request.produce().get().matchable()) {
                if (!(partition.topic() instanceof TopicReference.Resolved topic)
                        || !topic.name().equals(selector.topic().get())
                        || selector.partition().isPresent() && selector.partition().get() != partition.partition()) {
                    continue;
                }
                keys.add(switch (scope) {
                    case TOPIC_PARTITION -> topic.name() + "-" + partition.partition();
                    case BROKER -> "broker-" + brokerId;
                    case CLUSTER -> "cluster";
                });
                if (scope != OccurrenceScope.TOPIC_PARTITION) {
                    break;
                }
            }
            return keys;
        }
        return List.of(switch (scope) {
            case BROKER -> "broker-" + brokerId;
            default -> "cluster";
        });
    }
}
