// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;

/**
 * The coordinator, transaction-state and group-state facts the catalogue states (#525, S19), each one generic {@link StateInvariant} named as the
 * specialised oracle it replaced named it, so a consumer's results keep the names of the obligations they read.
 */
final class StateFacts {
    private StateFacts() {}

    /** The group's coordinator is {@code broker} at both witnesses. */
    static StateInvariantOracle groupPlacement(String group, int broker, String before, String after) {
        return new StateInvariantOracle("group placement " + group + " on " + broker,
                List.of(new StateInvariant.CoordinatorIs(CoordinatorKind.GROUP, group, broker, List.of(before, after))));
    }

    /** The transaction coordinator of the transactional id is {@code broker} at both witnesses. */
    static StateInvariantOracle transactionPlacement(String transactionalId, int broker, String before, String after) {
        return new StateInvariantOracle("transaction placement " + transactionalId + " on " + broker,
                List.of(new StateInvariant.CoordinatorIs(CoordinatorKind.TRANSACTION, transactionalId, broker, List.of(before, after))));
    }

    /** The transaction coordinator of the transactional id differs between the two witnesses. */
    static StateInvariantOracle transactionCoordinatorMoved(String transactionalId, String before, String after) {
        return new StateInvariantOracle("transaction coordinator moved " + transactionalId,
                List.of(new StateInvariant.CoordinatorChanged(CoordinatorKind.TRANSACTION, transactionalId, before, after)));
    }

    /** The explicitly aborted transaction has no open state at the witness. */
    static StateInvariantOracle abortedTransactionClosed(String witness, String transactionalId) {
        return new StateInvariantOracle("aborted transaction closed " + transactionalId,
                List.of(new StateInvariant.TransactionResolved(witness, transactionalId, StateInvariant.TransactionResolution.ABORTED)));
    }

    /** The group's members at {@code witness}: their count, their relation to the members at {@code previous}, and the observed-member tie. */
    static StateInvariantOracle members(String group, String witness, int count, String previous, StateInvariant.MembershipRelation relation, String heartbeatAfter) {
        return new StateInvariantOracle("group " + group + " members at " + witness + " = " + count + " " + relation,
                List.of(new StateInvariant.GroupMembers(group, witness, count, previous, relation, heartbeatAfter)));
    }
}
