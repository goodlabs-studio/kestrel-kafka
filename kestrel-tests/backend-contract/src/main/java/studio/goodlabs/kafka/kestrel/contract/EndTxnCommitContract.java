// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.DetailRequest;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Whether an EndTxn asked to commit or to abort is reported on its {@code RequestObserved} (ADR-0006, amendment of #56).
 * Required of a backend that advertises {@link ObservationCapabilities#END_TXN_COMMIT}.
 *
 * <p>The independent evidence is the request itself ({@link DetailRequest#carries()}): two EndTxn requests that differ only in
 * the commit flag. An abort is a reported {@code false}, which is not the same as the request not being an EndTxn. A backend
 * answers the request however it can (nobody opened this transaction); what it carried is what is observed.
 */
public interface EndTxnCommitContract extends RequestDetailsFixture {

    @Test
    default void aCommitAndAnAbortAreDistinguishable() {
        assumeAdvertised(ObservationCapabilities.END_TXN_COMMIT);

        List<ScenarioEvent.RequestObserved> observed = observedFor(DetailRequest.END_TXN_COMMIT, DetailRequest.END_TXN_ABORT);

        assertThat(observed.get(0).details().endTxnCommit()).as("a commit").contains(true);
        assertThat(observed.get(1).details().endTxnCommit()).as("an abort is a reported false, not an absent value").contains(false);
    }

    @Test
    default void aRequestThatIsNotAnEndTxnCarriesNoCommitFlag() {
        assumeAdvertised(ObservationCapabilities.END_TXN_COMMIT);

        List<ScenarioEvent.RequestObserved> observed = observedFor(
                DetailRequest.PRODUCE_ACKS_ALL, DetailRequest.METADATA_TWO_TOPICS, DetailRequest.OFFSET_FETCH_V8_TWO_GROUPS,
                DetailRequest.FIND_COORDINATOR_V3_TRANSACTION, DetailRequest.LEAVE_GROUP_V3);

        assertThat(observed).allSatisfy(r -> assertThat(r.details().endTxnCommit())
                .as("%s has no commit flag, so none is reported (not false)", r.api())
                .isEmpty());
    }
}
