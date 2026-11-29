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
 * The scenario {@code produce.before-apply-disconnect} (#299, ADR-0009, ADR-0021): the connection is closed after the broker
 * has been sent a Produce and before the interposer, or the simulator's transport, hands it on to be applied. A producer that
 * does not retry is told the send failed, <em>the log still holds nothing</em> (the request was never applied), and the next
 * send succeeds.
 *
 * <p>That the request was never applied is read from the log by a client on a listener no rule can see, at the moment after the
 * fault and before anything else was sent; it is not inferred from the producer having been told of a failure, which a
 * request that was applied and never acknowledged would also produce. The producer does not retry, so a retry cannot
 * stand in for the original.
 */
public final class BeforeApplyDisconnect {

    public static final String SCENARIO = "produce.before-apply-disconnect";
    public static final String VARIANT = "default";
    public static final String TOPIC = "before-apply-topic";

    /** Both sides use the same class of mechanism: the connection is closed by the transport before the request is applied. */
    public static final String MECHANISM = "transport";

    /** The record sent after the fault: the only one the log may ever hold. */
    public static final List<String> VALUES = List.of("recovered");

    private BeforeApplyDisconnect() {}

    public static Map<String, String> clientConfig() {
        Map<String, String> config = new TreeMap<>();
        config.put("acks", "all");
        config.put("enable.idempotence", "false");
        config.put("retries", "0");
        config.put("request.timeout.ms", "3000");
        config.put("delivery.timeout.ms", "5000");
        return config;
    }

    /** Everything a workload established, from sources independent of the mechanism that induced the fault. */
    public record Facts(
            boolean faultAppliedBeforeApply,
            boolean connectionClosedByThatFault,
            boolean requestNeverAnswered,
            boolean producerToldFailure,
            long endOffsetAfterFault,
            long recoveredOffset,
            long end,
            PhysicalLogScan.Result scan,
            boolean eventsComplete) {}

    public static Comparison.Contract contract() {
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("fault-before-apply-connection-closed", "true");
        expected.put("request-never-answered", "true");
        expected.put("producer-told-failure", "true");
        expected.put("end-offset-after-fault", "0");
        expected.put("recovered-offset", "0");
        expected.put("end-offset", "1");
        expected.put("log-values", String.join(",", VALUES));
        expected.put("physical-scan", "complete=true;unique=ESTABLISHED;no-loss=ESTABLISHED");
        return new Comparison.Contract(Set.copyOf(expected.keySet()), expected);
    }

    /**
     * The observables a run is compared on. The fault is {@code ESTABLISHED} only when the events show it applied before the
     * request, the connection closed by it, and no response for that request, and the producer was told it failed: a client
     * that merely completed shows none of that.
     */
    public static SideRunner.Executed observe(Facts facts) {
        PhysicalLogScan.Result scan = facts.scan();
        Map<String, String> observed = new LinkedHashMap<>();
        observed.put("fault-before-apply-connection-closed", Boolean.toString(facts.faultAppliedBeforeApply() && facts.connectionClosedByThatFault()));
        observed.put("request-never-answered", Boolean.toString(facts.requestNeverAnswered()));
        observed.put("producer-told-failure", Boolean.toString(facts.producerToldFailure()));
        observed.put("end-offset-after-fault", Long.toString(facts.endOffsetAfterFault()));
        observed.put("recovered-offset", Long.toString(facts.recoveredOffset()));
        observed.put("end-offset", Long.toString(facts.end()));
        observed.put("log-values", String.join(",", scan.entries().stream().map(PhysicalLogScan.Entry::logicalId).toList()));
        observed.put("physical-scan", "complete=" + scan.complete() + ";unique=" + scan.uniqueness() + ";no-loss=" + scan.noLoss(VALUES));
        RunRecord.FaultEvidence evidence = facts.faultAppliedBeforeApply() && facts.connectionClosedByThatFault()
                        && facts.requestNeverAnswered() && facts.producerToldFailure()
                ? RunRecord.FaultEvidence.ESTABLISHED
                : RunRecord.FaultEvidence.NOT_ESTABLISHED;
        return new SideRunner.Executed(observed, evidence, facts.eventsComplete() && scan.complete());
    }
}
