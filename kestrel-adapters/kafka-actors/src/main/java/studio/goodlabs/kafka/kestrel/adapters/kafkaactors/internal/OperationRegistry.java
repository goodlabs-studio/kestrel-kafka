// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

/**
 * The session's ownership of operations that outlive their starting action, keyed by that action's ordinal. Ownership is established
 * before a worker exists ({@link #launch} registers, then starts), and an operation leaves the registry only when its thread is
 * confirmed terminated; a cleanup that cannot stop it leaves it registered, so a later cleanup can retry and nothing is forgotten
 * while it may still be running.
 */
final class OperationRegistry {
    /** What cleanup needs of an owned operation. */
    interface Managed {
        String owner();
        String name();
        /** Ask the operation to stop and unblock whatever it waits on; idempotent and non-blocking. */
        void cancel();
        /** Wait until the absolute deadline for the operation to end; whether it has. */
        boolean terminate(long deadlineNanos);
        boolean terminated();
    }

    /** An owned operation; {@code op} is present when its result can be awaited. */
    record Entry(Managed managed, AsyncOperation<?> op, int timeoutMillis) {}

    private final Map<ActionId, Entry> owned = new LinkedHashMap<>();

    /** Register an operation that has not been started. Registration fails, leaving the operation unstarted, if the action already owns one. */
    <T> AsyncOperation<T> register(ActionId ordinal, AsyncOperation<T> op, int timeoutMillis) {
        if (op.started()) throw new IllegalStateException("an operation must be registered before it is started");
        if (owned.putIfAbsent(ordinal, new Entry(op, op, timeoutMillis)) != null)
            throw new IllegalStateException("an operation is already outstanding at action " + ordinal);
        return op;
    }

    /** Own, then start: the worker never exists outside the registry. */
    <T> AsyncOperation<T> launch(ActionId ordinal, String owner, String name, Callable<T> work, Runnable unblock, int timeoutMillis) {
        return register(ordinal, new AsyncOperation<>(owner, name, work, unblock), timeoutMillis).start();
    }

    /** Track an operation that cannot be awaited, only cleaned up. */
    void register(ActionId ordinal, Managed managed) {
        if (owned.putIfAbsent(ordinal, new Entry(managed, null, 0)) != null)
            throw new IllegalStateException("an operation is already outstanding at action " + ordinal);
    }

    Entry get(ActionId ordinal) { return owned.get(ordinal); }

    /** Stop owning an operation the caller has awaited; it must have terminated, which is enforced here rather than assumed. */
    void release(ActionId ordinal) {
        var entry = owned.get(ordinal);
        if (entry == null) return;
        if (!entry.managed().terminated())
            throw new IllegalStateException("operation " + entry.managed().name() + " has not terminated and cannot be released");
        owned.remove(ordinal);
    }

    boolean isEmpty() { return owned.isEmpty(); }

    int size() { return owned.size(); }

    /** Ask every operation {@code owner} holds ({@code null} means all of them) to stop, without waiting for any. */
    void signal(String owner) {
        for (var entry : owned.values()) if (owner == null || entry.managed().owner().equals(owner)) entry.managed().cancel();
    }

    /**
     * Signal every operation {@code owner} holds, then wait for each against the one absolute {@code deadlineNanos}. Operations
     * confirmed terminated are released; the others stay registered. Returns a description of each operation that did not stop.
     */
    List<String> terminate(String owner, long deadlineNanos) {
        signal(owner);
        var failures = new ArrayList<String>();
        for (var entry : new ArrayList<>(owned.entrySet())) {
            if (owner != null && !entry.getValue().managed().owner().equals(owner)) continue;
            if (entry.getValue().managed().terminate(deadlineNanos)) owned.remove(entry.getKey());
            else failures.add("outstanding operation " + entry.getValue().managed().name() + " did not terminate within the cleanup budget");
        }
        return failures;
    }
}
