// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;

/** Independent transaction state observations. A missing transaction is not expiry evidence. */
public final class TransactionExpiryEvidence {
    private TransactionExpiryEvidence() {}

    public static StateValue.TransactionStateValue initial(StateSnapshot snapshot, StateQuery.TransactionState query, int expectedTimeoutMillis) {
        var state = observed(snapshot,query);
        if (!state.exists() || !state.state().equals("Ongoing") || state.timeoutMs()!=expectedTimeoutMillis || state.startMs().isEmpty() || state.producerId()<0 || state.producerEpoch()<0)
            throw new IllegalArgumentException("expected an ongoing transaction with the declared timeout and actual producer identity");
        return state;
    }

    public static boolean expired(StateValue.TransactionStateValue initial, StateSnapshot snapshot, StateQuery.TransactionState query) {
        var state=observed(snapshot,query);
        if (!state.exists() || state.producerId()!=initial.producerId() || state.producerEpoch()<initial.producerEpoch())
            throw new IllegalArgumentException("transaction identity disappeared, changed or regressed during expiry wait");
        if (state.state().equals("Ongoing")) {
            if (state.producerEpoch()!=initial.producerEpoch() || !state.startMs().equals(initial.startMs()) || state.timeoutMs()!=initial.timeoutMs())
                throw new IllegalArgumentException("open transaction changed during expiry wait");
            return false;
        }
        if (!state.state().equals("Empty") && !state.state().equals("CompleteAbort"))
            throw new IllegalArgumentException("unexpected transaction state during expiry wait: " + state.state());
        return state.startMs().isEmpty() && state.partitions().isEmpty() && state.producerEpoch()>initial.producerEpoch();
    }

    private static StateValue.TransactionStateValue observed(StateSnapshot snapshot, StateQuery.TransactionState query) {
        if (snapshot==null || !snapshot.query().equals(query) || !(snapshot.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TransactionStateValue txn))
            throw new IllegalArgumentException("transaction state unavailable or does not answer the requested identity");
        return txn;
    }
}
