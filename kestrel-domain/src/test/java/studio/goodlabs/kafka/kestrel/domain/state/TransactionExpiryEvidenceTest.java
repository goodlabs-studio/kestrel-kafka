// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;

import java.util.List;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import static org.junit.jupiter.api.Assertions.*;

class TransactionExpiryEvidenceTest {
    private static final StateQuery.TransactionState QUERY = new StateQuery.TransactionState("txn");
    private static final List<TopicPartition> PARTITIONS = List.of(new TopicPartition("orders", 0));
    private static StateSnapshot state(String status, long pid, int epoch, int timeout, boolean open) {
        return StateSnapshot.unordered(QUERY, new StateValue.TransactionStateValue("txn", true, status, pid, epoch,
                timeout, open ? OptionalLong.of(100) : OptionalLong.empty(), open ? PARTITIONS : List.of()), "test");
    }
    private static StateValue.TransactionStateValue initial() {
        return TransactionExpiryEvidence.initial(state("Ongoing", 5, 1, 2000, true), QUERY, 2000);
    }
    @Test void expiryRequiresSameProducerAdvancedEpochAndNoOpenTransaction() {
        var prior = initial();
        assertFalse(TransactionExpiryEvidence.expired(prior, state("Ongoing", 5, 1, 2000, true), QUERY));
        assertFalse(TransactionExpiryEvidence.expired(prior, state("Empty", 5, 1, 2000, false), QUERY));
        assertFalse(TransactionExpiryEvidence.expired(prior, state("CompleteAbort", 5, 2, 2000, true), QUERY));
        assertTrue(TransactionExpiryEvidence.expired(prior, state("Empty", 5, 2, 2000, false), QUERY));
        assertTrue(TransactionExpiryEvidence.expired(prior, state("CompleteAbort", 5, 2, 2000, false), QUERY));
    }
    @Test void contradictoryOrUnavailableEvidenceNeverAuthorizesResume() {
        var prior = initial();
        assertThrows(IllegalArgumentException.class, () -> TransactionExpiryEvidence.expired(prior, state("Empty", 6, 2, 2000, false), QUERY));
        assertThrows(IllegalArgumentException.class, () -> TransactionExpiryEvidence.expired(prior, state("Empty", 5, 0, 2000, false), QUERY));
        assertThrows(IllegalArgumentException.class, () -> TransactionExpiryEvidence.expired(prior, state("Ongoing", 5, 2, 2000, true), QUERY));
        assertThrows(IllegalArgumentException.class, () -> TransactionExpiryEvidence.expired(prior, state("CompleteCommit", 5, 2, 2000, false), QUERY));
        assertThrows(IllegalArgumentException.class, () -> TransactionExpiryEvidence.expired(prior, null, QUERY));
        var missing = StateSnapshot.unordered(QUERY, new StateValue.TransactionStateValue("txn", false, "", 0, 0, 0, OptionalLong.empty(), List.of()), "test");
        assertThrows(IllegalArgumentException.class, () -> TransactionExpiryEvidence.expired(prior, missing, QUERY));
        var unavailable = new StateSnapshot(QUERY, new StateAnswer.Unavailable("not readable"), OptionalLong.empty(), ConsistencyGuarantee.UNORDERED, "test");
        assertThrows(IllegalArgumentException.class, () -> TransactionExpiryEvidence.expired(prior, unavailable, QUERY));
        assertThrows(IllegalArgumentException.class, () -> TransactionExpiryEvidence.initial(state("Ongoing", 5, 1, 3000, true), QUERY, 2000));
        assertThrows(IllegalArgumentException.class, () -> TransactionExpiryEvidence.initial(state("Empty", 5, 1, 2000, false), QUERY, 2000));
    }
}
