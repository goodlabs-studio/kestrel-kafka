// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.scenario.ClientOperationAdmission;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The wire form of what a client reports for the operations that send records, Produce and SeedRecord (feature
 * scenario.client-operation-receipts.v1, operation and evidence algebra slice S13). Admission is the one the Java embedding applies
 * ({@link ClientOperationAdmission}): every such action has a receipt for exactly its records, and an action with none was skipped, so the
 * run is invalid. The receipts are claims; the independent evidence of the definition judges what the records came to.
 */
final class ClientOperationReports {
    static final String FEATURE = studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.CLIENT_OPERATION_RECEIPTS;
    static final String TRANSACTION_FEATURE = studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.TRANSACTION_RECEIPTS;

    private ClientOperationReports() {}

    static boolean isClientOperation(RemoteProto.ActorAction action) {
        return action.hasProduce() || action.hasAwaitAcks() || action.hasSeedRecord() || action.hasBeginTransaction() || action.hasEndTransaction() || action.hasAbandonTransaction();
    }

    private static ClientOperationReport.Ack ack(RemoteProto.ActorSentRecord r) {
        if (r.hasOffset() != r.getError().isEmpty()) throw new IllegalArgumentException("a sent record is acknowledged at an offset or failed with an error, never both or neither");
        if (r.getNotAttempted() && r.getError().isEmpty()) throw new IllegalArgumentException("a record that was never attempted failed with an error");
        return new ClientOperationReport.Ack(r.getTopic(), r.getPartition(), r.hasOffset() ? r.getOffset() : -1, r.hasKey() ? r.getKey() : null, r.getValue(), r.getError(), !r.getNotAttempted());
    }

    /** The receipts of a report, decoded and not yet admitted against a plan; empty when it reports none. Malformed is an invalid argument. */
    static Optional<ClientOperationReport> decode(RemoteProto.ActorCompletionReport report) {
        var receipts = new ArrayList<ClientOperationReport.Receipt>();
        try {
            for (var r : report.getOperationReceiptsList()) {
                var id = ActionRefs.idOf(r.getAction());
                receipts.add(switch (r.getOperationCase()) {
                    case PRODUCE -> new ClientOperationReport.Produced(id, r.getProduce().getActor(), r.getProduce().getRecordsList().stream().map(ClientOperationReports::ack).toList());
                    case SEED -> new ClientOperationReport.Seeded(id, ack(r.getSeed().getRecord()));
                    case BEGIN -> new ClientOperationReport.Began(id, r.getBegin().getActor(), identity(r.getBegin().hasIdentity(), r.getBegin().getIdentity()), r.getBegin().getError());
                    case END -> new ClientOperationReport.Ended(id, r.getEnd().getActor(), r.getEnd().getCommit(), identity(r.getEnd().hasIdentity(), r.getEnd().getIdentity()), r.getEnd().getError());
                    case ABANDON -> new ClientOperationReport.Abandoned(id, r.getAbandon().getActor(), r.getAbandon().getAbortAttempted(), r.getAbandon().getAbortError());
                    default -> throw new IllegalArgumentException("the operation receipt states nothing");
                });
            }
            return receipts.isEmpty() ? Optional.empty() : Optional.of(new ClientOperationReport(receipts));
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "invalid client operation report: " + bad.getMessage());
        }
    }

    /** The decoded receipts of a completion and their admission against the whole plan: a send action with no receipt is refused. */
    static Optional<ClientOperationReport> domain(RemoteProto.ActorWorkload plan, RemoteProto.ActorCompletionReport report) {
        var decoded = decode(report);
        try {
            var actions = ReportActions.select(plan, a -> isClientOperation(a) || a.hasQueueProduce() || a.hasBindPartition());
            ClientOperationAdmission.validate(plan.getTopic(), actions, ControlLaneReports.domain(report).map(ControlLaneReport::receipts).orElse(List.of()),
                    decoded.map(ClientOperationReport::receipts).orElse(List.of()));
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "invalid client operation report: " + bad.getMessage());
        }
        return decoded;
    }

    private static Optional<ClientOperationReport.Identity> identity(boolean present, RemoteProto.ActorHeldIdentity wire) {
        if (!present) return Optional.empty();
        if (wire.getEpoch() > Short.MAX_VALUE) throw new IllegalArgumentException("a producer epoch is a 16-bit value");
        return Optional.of(new ClientOperationReport.Identity(wire.getProducerId(), wire.getEpoch()));
    }

    private static RemoteProto.ActorHeldIdentity encode(ClientOperationReport.Identity identity) {
        return RemoteProto.ActorHeldIdentity.newBuilder().setProducerId(identity.producerId()).setEpoch(identity.epoch()).build();
    }

    private static RemoteProto.ActorSentRecord.Builder encode(ClientOperationReport.Ack a) {
        var wire = RemoteProto.ActorSentRecord.newBuilder().setTopic(a.topic()).setPartition(a.partition()).setValue(a.value()).setError(a.error()).setNotAttempted(!a.attempted());
        if (a.acknowledged()) wire.setOffset(a.offset());
        if (a.key() != null) wire.setKey(a.key());
        return wire;
    }

    static RemoteProto.ActorClientOperationReceipt.Builder encode(ClientOperationReport.Receipt receipt) {
        var wire = RemoteProto.ActorClientOperationReceipt.newBuilder().setAction(ActionRefs.encode(receipt.action()));
        if (receipt instanceof ClientOperationReport.Produced p) {
            var produce = RemoteProto.ActorProduceReceipt.newBuilder().setActor(p.actor());
            p.acks().forEach(a -> produce.addRecords(encode(a)));
            wire.setProduce(produce);
        } else if (receipt instanceof ClientOperationReport.Seeded s) {
            wire.setSeed(RemoteProto.ActorSeedReceipt.newBuilder().setRecord(encode(s.ack())));
        } else if (receipt instanceof ClientOperationReport.Began b) {
            var begin = RemoteProto.ActorBeginReceipt.newBuilder().setActor(b.actor()).setError(b.error());
            b.identity().ifPresent(i -> begin.setIdentity(encode(i)));
            wire.setBegin(begin);
        } else if (receipt instanceof ClientOperationReport.Ended e) {
            var end = RemoteProto.ActorEndReceipt.newBuilder().setActor(e.actor()).setCommit(e.commit()).setError(e.error());
            e.identity().ifPresent(i -> end.setIdentity(encode(i)));
            wire.setEnd(end);
        } else {
            var a = (ClientOperationReport.Abandoned) receipt;
            wire.setAbandon(RemoteProto.ActorAbandonReceipt.newBuilder().setActor(a.actor()).setAbortAttempted(a.abortAttempted()).setAbortError(a.abortError()));
        }
        return wire;
    }
}
