// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The scenario {@code produce.lost-ack-retry}, variant {@code withhold-before-send} (#299, ADR-0009, ADR-0021): an idempotent
 * producer's request is applied, the broker's genuine response is withheld before it reaches the client, and the producer
 * retries and succeeds.
 *
 * <p>The scenario asserts one <em>invariant</em>: the logical record is stored exactly once and the producer recovers. The
 * variant is the stimulus (a response withheld at {@code BEFORE_SEND}) and the evidence that it happened. It is written once
 * and run against the real Apache Kafka reference through the interposer and against the production kfake backend, so the
 * two sides cannot be asked different questions.
 *
 * <p><b>What a run must show, on its own and independently of the other side</b> ({@link #contract()}). Each observable is
 * derived from a source the fault mechanism does not control: the events recorded for the fault, the producer's own
 * callbacks, and a scan of the log read by a client on a listener no rule can see.
 *
 * <p><b>Scope of the offset assertion.</b> The records of the batch are asserted contiguous from the end offset witnessed
 * <em>before</em> the fault, and the end offset is that plus the number of records. That holds because the topic is fresh,
 * has one partition and one writer, and is not transactional (no transaction marker takes an offset). It is a claim about
 * this scenario's log, not about offsets in general, and no claim is made across partitions.
 */
public final class LostAckRetry {

    public static final String SCENARIO = "produce.lost-ack-retry";
    public static final String VARIANT = "withhold-before-send";
    public static final String TOPIC = "lost-ack-topic";

    /** The mechanism both sides use: a genuine response is held back before it is written to the client (ADR-0015 section 5). */
    public static final String MECHANISM = "wire-loss";

    /** The records the workload sends, in order: the one whose acknowledgment is lost, then one that shows progress. */
    public static final List<String> VALUES = List.of("once", "next");

    private LostAckRetry() {}

    /** The configuration of the producer, recorded in the provenance of both sides: it is part of what is verified. */
    public static Map<String, String> clientConfig() {
        Map<String, String> config = new TreeMap<>();
        config.put("acks", "all");
        config.put("enable.idempotence", "true");
        config.put("max.in.flight.requests.per.connection", "5");
        config.put("request.timeout.ms", "2000");
        config.put("delivery.timeout.ms", "30000");
        config.put("retry.backoff.ms", "50");
        return config;
    }

    /** Everything a workload established, from sources independent of the mechanism that induced the fault. */
    public record Facts(
            boolean idempotentProducerObserved,
            boolean responseWithheld,
            boolean withheldNeverWritten,
            boolean retried,
            boolean retrySameIdentity,
            List<Long> ackedOffsets,
            boolean progressedAfterRecovery,
            long initialEnd,
            long end,
            PhysicalLogScan.Result scan,
            boolean eventsComplete) {

        public Facts {
            ackedOffsets = List.copyOf(ackedOffsets);
        }
    }

    public static Comparison.Contract contract() {
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("idempotent-producer", "true");
        expected.put("ack-withheld-never-written", "true");
        expected.put("retried-same-identity", "true");
        expected.put("acked-offsets", "0,1");
        expected.put("progress-after-recovery", "true");
        expected.put("end-offset", "2");
        expected.put("log-values", String.join(",", VALUES));
        expected.put("physical-scan", "complete=true;unique=ESTABLISHED;no-loss=ESTABLISHED");
        expected.put("logical-order", "ESTABLISHED");
        expected.put("contiguous-from-initial-end", "true");
        return new Comparison.Contract(Set.copyOf(expected.keySet()), expected);
    }

    /**
     * The observables a run is compared on, and what they establish. The fault is {@code ESTABLISHED} only when the events
     * show the response of the Produce was withheld, never written, and the producer retried: a client that merely
     * completed shows none of that. The trace is complete only when the events and the scan both are.
     */
    public static SideRunner.Executed observe(Facts facts) {
        PhysicalLogScan.Result scan = facts.scan();
        Map<String, String> observed = new LinkedHashMap<>();
        observed.put("idempotent-producer", Boolean.toString(facts.idempotentProducerObserved()));
        observed.put("ack-withheld-never-written", Boolean.toString(facts.responseWithheld() && facts.withheldNeverWritten()));
        observed.put("retried-same-identity", Boolean.toString(facts.retried() && facts.retrySameIdentity()));
        observed.put("acked-offsets", String.join(",", facts.ackedOffsets().stream().map(String::valueOf).toList()));
        observed.put("progress-after-recovery", Boolean.toString(facts.progressedAfterRecovery()));
        observed.put("end-offset", Long.toString(facts.end()));
        observed.put("log-values", String.join(",", scan.entries().stream().map(PhysicalLogScan.Entry::logicalId).toList()));
        observed.put("physical-scan", "complete=" + scan.complete() + ";unique=" + scan.uniqueness()
                + ";no-loss=" + scan.noLoss(VALUES));
        observed.put("logical-order", scan.logicalOrder(TOPIC, 0, VALUES).toString());
        observed.put("contiguous-from-initial-end", Boolean.toString(contiguous(scan, facts.initialEnd())));
        RunRecord.FaultEvidence evidence = facts.responseWithheld() && facts.withheldNeverWritten() && facts.retried()
                ? RunRecord.FaultEvidence.ESTABLISHED
                : RunRecord.FaultEvidence.NOT_ESTABLISHED;
        return new SideRunner.Executed(observed, evidence, facts.eventsComplete() && scan.complete());
    }

    private static boolean contiguous(PhysicalLogScan.Result scan, long initialEnd) {
        long expected = initialEnd;
        for (PhysicalLogScan.Entry entry : scan.entries()) {
            if (entry.offset() != expected++) {
                return false;
            }
        }
        return true;
    }
}
