// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.ArrayList;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackOracle;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReadAdmission;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The wire form of the reads a client reports for a typed plan (feature scenario.actor-read.v1, #455). Admission is the one the
 * Java embedding applies ({@link ActorReadAdmission}); whether the records are the declared ones is judged by the domain oracle.
 */
final class ActorReadReports {
    static final String FEATURE = "scenario.actor-read.v1";

    private ActorReadReports() {}

    static boolean isRead(RemoteProto.ActorAction action) {
        return action.hasReadback() || action.hasReadTopics() || action.hasNoCommittedRecords()
                || action.hasReadValuesWindow() && action.getReadValuesWindow().getLogWitness().isEmpty();
    }

    static ReadIsolation isolation(RemoteProto.ReadIsolation wire) {
        return switch (wire) {
            case READ_ISOLATION_READ_UNCOMMITTED -> ReadIsolation.READ_UNCOMMITTED;
            case READ_ISOLATION_READ_COMMITTED -> ReadIsolation.READ_COMMITTED;
            default -> throw new IllegalArgumentException("the read isolation is not stated");
        };
    }

    private static ActorReadReport.Kind kind(RemoteProto.ActorReadKind wire) {
        return switch (wire) {
            case ACTOR_READ_KIND_READBACK -> ActorReadReport.Kind.READBACK;
            case ACTOR_READ_KIND_READ_TOPICS -> ActorReadReport.Kind.READ_TOPICS;
            case ACTOR_READ_KIND_READ_WINDOW -> ActorReadReport.Kind.READ_WINDOW;
            case ACTOR_READ_KIND_NO_COMMITTED_RECORDS -> ActorReadReport.Kind.NO_COMMITTED_RECORDS;
            default -> throw new IllegalArgumentException("the read kind is not stated");
        };
    }

    /** The domain report and its admission against the plan, or empty when the client reported no read. Malformed is an invalid argument. */
    static Optional<ActorReadReport> domain(RemoteProto.ActorWorkload plan, RemoteProto.ActorCompletionReport report) {
        var reads = new ArrayList<ActorReadReport.Read>();
        try {
            for (var read : report.getReadsList()) {
                var records = new ArrayList<ActorReadReport.ObservedRecord>();
                for (var r : read.getRecordsList()) {
                    records.add(new ActorReadReport.ObservedRecord(r.getTopic(), r.getPartition(), r.getOffset(),
                            r.hasKey() ? r.getKey() : null, r.hasValue() ? r.getValue() : null));
                }
                reads.add(new ActorReadReport.Read(read.getActionOrdinal(), kind(read.getKind()), isolation(read.getIsolation()), read.getElapsedMillis(), records));
            }
            var actions = ReportActions.select(plan, ActorReadReports::isRead);
            ActorReadAdmission.validate(plan.getTopic(), actions, reads);
            return reads.isEmpty() ? Optional.empty() : Optional.of(new ActorReadReport(reads));
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "invalid actor read report: " + bad.getMessage());
        }
    }

    static RemoteProto.ActorReadObservation.Builder encode(ActorReadReport.Read read) {
        var wire = RemoteProto.ActorReadObservation.newBuilder().setActionOrdinal(read.ordinal()).setKind(switch (read.kind()) {
            case READBACK -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_READBACK;
            case READ_TOPICS -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_READ_TOPICS;
            case READ_WINDOW -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_READ_WINDOW;
            case NO_COMMITTED_RECORDS -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_NO_COMMITTED_RECORDS;
        }).setIsolation(read.isolation() == ReadIsolation.READ_COMMITTED ? RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED
                : RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED).setElapsedMillis(read.elapsedMillis());
        for (var r : read.records()) {
            var record = RemoteProto.ActorObservedRecord.newBuilder().setTopic(r.topic()).setPartition(r.partition()).setOffset(r.offset());
            if (r.key() != null) record.setKey(r.key());
            if (r.value() != null) record.setValue(r.value());
            wire.addRecords(record);
        }
        return wire;
    }

    private static RemoteProto.ActorReadKind wireKind(ActorReadReport.Kind kind) {
        return switch (kind) {
            case READBACK -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_READBACK;
            case READ_TOPICS -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_READ_TOPICS;
            case READ_WINDOW -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_READ_WINDOW;
            case NO_COMMITTED_RECORDS -> RemoteProto.ActorReadKind.ACTOR_READ_KIND_NO_COMMITTED_RECORDS;
        };
    }

    private static RemoteProto.ReadIsolation wireIsolation(ReadIsolation isolation) {
        return isolation == ReadIsolation.READ_COMMITTED ? RemoteProto.ReadIsolation.READ_ISOLATION_READ_COMMITTED
                : RemoteProto.ReadIsolation.READ_ISOLATION_READ_UNCOMMITTED;
    }

    static RemoteProto.ActorReadAssertion assertion(ActorReadOracle oracle) {
        var wire = RemoteProto.ActorReadAssertion.newBuilder();
        for (var read : oracle.reads()) {
            var e = RemoteProto.ActorReadExpectation.newBuilder().setActionOrdinal(read.ordinal()).setKind(wireKind(read.kind())).setIsolation(wireIsolation(read.isolation()));
            if (read instanceof ActorReadOracle.Prefix prefix) {
                for (var topic : prefix.topics()) {
                    var t = RemoteProto.ActorTopicPrefix.newBuilder().setTopic(topic.topic());
                    for (var r : topic.records()) {
                        var record = RemoteProto.CatalogueExpectedRecord.newBuilder().setPartition(r.partition()).setOffset(r.offset()).setValue(r.value());
                        if (r.key() != null) record.setKey(r.key());
                        t.addRecords(record);
                    }
                    e.addTopics(t);
                }
            } else if (read instanceof ActorReadOracle.Window window) {
                e.setTopic(window.topic()).setPartition(window.partition()).addAllValues(window.values());
            }
            wire.addReads(e);
        }
        return wire.build();
    }

    static ActorReadOracle oracle(RemoteProto.ActorReadAssertion wire) {
        var reads = new ArrayList<ActorReadOracle.Expected>();
        for (var e : wire.getReadsList()) {
            var kind = kind(e.getKind());
            var isolation = isolation(e.getIsolation());
            if (kind == ActorReadReport.Kind.READBACK || kind == ActorReadReport.Kind.READ_TOPICS) {
                var topics = new ArrayList<ActorReadOracle.TopicPrefix>();
                for (var t : e.getTopicsList()) {
                    topics.add(new ActorReadOracle.TopicPrefix(t.getTopic(), t.getRecordsList().stream().map(r ->
                            new ReadbackOracle.ExpectedRecord(r.getPartition(), r.getOffset(), r.hasKey() ? r.getKey() : null, r.getValue())).toList()));
                }
                reads.add(new ActorReadOracle.Prefix(e.getActionOrdinal(), kind, isolation, topics));
            } else {
                reads.add(new ActorReadOracle.Window(e.getActionOrdinal(), kind, isolation, e.getTopic(), e.getPartition(), e.getValuesList()));
            }
        }
        return new ActorReadOracle(reads);
    }
}
