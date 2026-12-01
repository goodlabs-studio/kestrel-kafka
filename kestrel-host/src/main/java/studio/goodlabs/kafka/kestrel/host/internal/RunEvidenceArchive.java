// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import com.google.protobuf.CodedOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.*;

/** Immutable, all-or-nothing typed evidence, separate from progress and report summaries. */
final class RunEvidenceArchive {
    static final int MAX_BYTES = 4 * 1024 * 1024;
    static final int HOST_BYTES = 64 * 1024 * 1024;
    static final int MAX_ITEMS = 16384;
    static final int PAGE_BYTES = 256 * 1024;
    private final RunEvidenceStatus status;
    private final String id;
    private final List<RunEvidenceItem> items;
    private final int bytes;

    private RunEvidenceArchive(RunEvidenceStatus status, String id, List<RunEvidenceItem> items, int bytes) {
        this.status = status;
        this.id = id;
        this.items = List.copyOf(items);
        this.bytes = bytes;
    }

    static RunEvidenceArchive unavailable(RunEvidenceStatus reason) {
        return new RunEvidenceArchive(reason, "", List.of(), 0);
    }

    static RunEvidenceArchive capture(Evidence evidence, WorkloadReport report) {
        long count = (long) evidence.trace().size() + evidence.witnesses().size() + (report == null ? 0 : 1);
        if (count > MAX_ITEMS) return unavailable(RunEvidenceStatus.RUN_EVIDENCE_STATUS_LIMIT_EXCEEDED);
        try {
            var builder = new Builder();
            for (var event : evidence.trace()) {
                if (!builder.add(RunEvidenceItem.newBuilder().setObservation(RemoteEvents.toWire(event)))) return tooLarge();
            }
            for (var entry : new TreeMap<>(evidence.witnesses()).entrySet()) {
                if (!builder.add(RunEvidenceItem.newBuilder().setWitness(NamedRunWitness.newBuilder()
                        .setName(entry.getKey()).setWitness(RemoteWitnesses.toWire(entry.getValue()))))) return tooLarge();
            }
            if (report != null && !builder.add(RunEvidenceItem.newBuilder().setWorkloadReport(report))) return tooLarge();
            return new RunEvidenceArchive(RunEvidenceStatus.RUN_EVIDENCE_STATUS_COMPLETE, UUID.randomUUID().toString(), builder.items, builder.bytes);
        } catch (RuntimeException cannotEncode) {
            return unavailable(RunEvidenceStatus.RUN_EVIDENCE_STATUS_CAPTURE_UNSUPPORTED);
        }
    }

    private static RunEvidenceArchive tooLarge() {
        return unavailable(RunEvidenceStatus.RUN_EVIDENCE_STATUS_LIMIT_EXCEEDED);
    }

    private static final class Builder {
        final List<RunEvidenceItem> items = new ArrayList<>();
        int bytes;
        boolean add(RunEvidenceItem.Builder builder) {
            var item = builder.setIndex(items.size() + 1).build();
            int size = CodedOutputStream.computeMessageSize(8, item);
            if (size > PAGE_BYTES || size > MAX_BYTES - bytes) return false;
            bytes += size;
            items.add(item);
            return true;
        }
    }

    /** Check terminal metadata and individual item fit before publishing any page. */
    RunEvidenceArchive fit(Run run) {
        if (status != RunEvidenceStatus.RUN_EVIDENCE_STATUS_COMPLETE) return this;
        int envelope = base(run).setNextAfterItem(items.size()).setEnd(true).build().getSerializedSize();
        if (envelope > PAGE_BYTES || envelope > MAX_BYTES - bytes) return tooLarge();
        for (var item : items) {
            if (CodedOutputStream.computeMessageSize(8, item) > PAGE_BYTES - envelope) return tooLarge();
        }
        return new RunEvidenceArchive(status, id, items, bytes + envelope);
    }

    int reservation() { return bytes; }

    private RunEvidencePage.Builder base(Run run) {
        var page = RunEvidencePage.newBuilder().setStatus(status).setSnapshotId(id).setRunId(run.getRunId())
                .setProvenance(run.getProvenance()).setExecution(run.getExecution()).setOutcome(run.getOutcome())
                .setTotalItems(items.size());
        if (run.hasEvidence()) page.setReference(run.getEvidence());
        return page;
    }

    RunEvidencePage page(ReadRunEvidenceRequest request, Run run) {
        int cursor = request.getAfterItem();
        if (cursor < 0 || cursor > items.size() || (!request.getSnapshotId().isEmpty() && !id.equals(request.getSnapshotId()))
                || (cursor != 0 && request.getSnapshotId().isEmpty())) {
            throw RemoteErrors.refusal(ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "invalid run evidence cursor");
        }
        var page = base(run);
        int envelope = page.clone().setNextAfterItem(items.size()).setEnd(true).build().getSerializedSize();
        if (envelope > PAGE_BYTES) throw RemoteErrors.refusal(ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED, "terminal evidence metadata exceeds page limit; use GetRun for the outcome");
        int remaining = PAGE_BYTES - envelope;
        while (cursor < items.size()) {
            var item = items.get(cursor);
            int size = CodedOutputStream.computeMessageSize(8, item);
            if (size > remaining) break;
            page.addItems(item);
            remaining -= size;
            cursor++;
        }
        return page.setNextAfterItem(cursor).setEnd(cursor == items.size()).build();
    }
}
