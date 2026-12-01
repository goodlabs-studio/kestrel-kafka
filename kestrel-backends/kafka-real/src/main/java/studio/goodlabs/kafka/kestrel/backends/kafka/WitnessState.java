// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The backend's own read of partition offsets, through the witness listener, so it is never matched by a rule or counted
 * in the session's events. It is <em>self-reported</em> state: it lets a scenario see the effect of a fault through the
 * ports, and the snapshot says so in its provenance. It is not what an independent conformance witness stands on; that
 * witness reads the log with a client of its own on the same witness listener.
 */
final class WitnessState implements StateInspectionPort, AutoCloseable {

    private static final long TIMEOUT_SECONDS = 30;

    private final Admin admin;
    private final String witnessBootstrap;
    private final Set<CapabilityId> advertised;
    private final AtomicBoolean closed = new AtomicBoolean();

    WitnessState(String witnessBootstrap, Set<CapabilityId> advertised) {
        Properties config = new Properties();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, witnessBootstrap);
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
        this.admin = Admin.create(config);
        this.witnessBootstrap = witnessBootstrap;
        this.advertised = Set.copyOf(advertised);
    }

    @Override
    public StateSnapshot snapshot(StateRequest request) {
        Set<CapabilityId> missing = new LinkedHashSet<>(request.requiredCapabilities());
        missing.removeAll(advertised);
        if (!missing.isEmpty()) {
            throw new BackendError.CapabilityMissing(missing, "the kafka backend cannot answer this read: it lacks " + missing);
        }
        if (closed.get()) {
            throw new BackendError.Closed("the session is closed");
        }
        if (request.query() instanceof StateQuery.LogRead query) return WitnessLog.read(witnessBootstrap, query);
        if (!(request.query() instanceof StateQuery.PartitionOffsets query)) {
            throw new BackendError.CapabilityMissing(Set.of(request.query().capability()),
                    "the kafka backend answers partition offsets and bounded logs only");
        }
        Map<org.apache.kafka.common.TopicPartition, OffsetSpec> earliest = new HashMap<>();
        Map<org.apache.kafka.common.TopicPartition, OffsetSpec> latest = new HashMap<>();
        for (TopicPartition partition : query.partitions()) {
            org.apache.kafka.common.TopicPartition kafka =
                    new org.apache.kafka.common.TopicPartition(partition.topic(), partition.partition());
            earliest.put(kafka, OffsetSpec.earliest());
            latest.put(kafka, OffsetSpec.latest());
        }
        try {
            ListOffsetsResult start = admin.listOffsets(earliest, new ListOffsetsOptions(IsolationLevel.READ_UNCOMMITTED));
            ListOffsetsResult end = admin.listOffsets(latest, new ListOffsetsOptions(IsolationLevel.READ_UNCOMMITTED));
            ListOffsetsResult stable = admin.listOffsets(latest, new ListOffsetsOptions(IsolationLevel.READ_COMMITTED));
            Map<TopicPartition, StateValue.PartitionOffset> offsets = new HashMap<>();
            for (TopicPartition partition : query.partitions()) {
                org.apache.kafka.common.TopicPartition kafka =
                        new org.apache.kafka.common.TopicPartition(partition.topic(), partition.partition());
                long logStart = start.partitionResult(kafka).get(TIMEOUT_SECONDS, TimeUnit.SECONDS).offset();
                long highWatermark = end.partitionResult(kafka).get(TIMEOUT_SECONDS, TimeUnit.SECONDS).offset();
                long lastStable = stable.partitionResult(kafka).get(TIMEOUT_SECONDS, TimeUnit.SECONDS).offset();
                offsets.put(partition, new StateValue.PartitionOffset(logStart, highWatermark, OptionalLong.of(lastStable)));
            }
            return new StateSnapshot(query, new StateAnswer.Present(new StateValue.PartitionOffsetsValue(offsets)),
                    OptionalLong.empty(), studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee.UNORDERED,
                    "self-reported by the kafka backend through the witness listener (Admin.listOffsets); not an independent witness");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                throw new BackendError.NotFound("no such partition in the cluster: " + e.getCause().getMessage());
            }
            throw new BackendError.TransportFailure("the offsets could not be read through the witness listener", e);
        } catch (TimeoutException e) {
            throw new BackendError.Timeout("the offsets were not answered within " + TIMEOUT_SECONDS + " s");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BackendError.Cancelled("interrupted while reading offsets");
        }
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            admin.close(java.time.Duration.ofSeconds(5));
        }
    }
}
