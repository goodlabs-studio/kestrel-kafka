// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.List;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackReport;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * The Java-only bridge for a retained legacy phase recipe: a catalogue revision whose workload is an ordered list of
 * {@link Catalogue.Phase phases} rather than a typed actor plan (consolidation design 8.4). KESTREL walks the phases, so the consumer
 * supplies only the two things it must own, performing an operation and reading back through its own client; it holds no checkpoint
 * name, no record value and no readback position, and it is handed inputs only (never an expected record or offset).
 *
 * <p>A phase runs its operation, then its readback if it declares one, then arrives at its checkpoint and waits for the engine's
 * resume. The report keyed by phase is built by the engine from what {@link Session#readback} actually returned. An operation the
 * executor does not declare, or one with no inputs-only form, is {@code Unsupported} at {@code PREFLIGHT}.
 *
 * <p><b>Retirement.</b> This is a bridge, not a binding contract: remote invocation carries typed actor actions only, so a legacy phase
 * recipe has no remote operation binding and its remote request is refused at preflight. It is removed in the first release after the
 * last registered legacy phase revision has a qualified typed-plan successor (consolidation design slice S7c) and no packaged consumer
 * binds it; a consumer then binds the successor through {@link OperationBinding}. It is a recorded intentional Java-only divergence.
 */
public interface PhaseExecutor {
    /** The client the operations use, declared before execution. */
    ClientProfile clientProfile();

    /** The recipe operations this executor performs; {@link Catalogue.Operation#READY} needs no client and is always admitted. */
    Set<Catalogue.Operation> operations();

    /** One run: opened once after the endpoints are published, closed once the last phase is done or the run ends. */
    Session open(BootstrapEndpoints endpoints) throws Exception;

    /** The inputs of one phase's operation: what to do, never what to expect. */
    record PhaseInputs(Catalogue.Operation operation, String topic, List<Catalogue.RecordInput> records) {
        public PhaseInputs { records = List.copyOf(records); }
    }

    /** What to read back: from the start of the topic, at this isolation. How much to read is the log's, not an expectation's. */
    record ReadRequest(String topic, ReadIsolation isolation) {}

    interface Session extends AutoCloseable {
        /** Performs the operation of one phase with the executor's own client. */
        void perform(PhaseInputs inputs) throws Exception;

        /** The records the executor's own client actually read; the engine judges them against the phase's declared readback. */
        List<ReadbackReport.ObservedRecord> readback(ReadRequest request) throws Exception;

        @Override void close();
    }
}
