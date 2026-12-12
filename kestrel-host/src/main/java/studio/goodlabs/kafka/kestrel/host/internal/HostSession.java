// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultHandle;

/**
 * One open or ended cluster as the host holds it: the handle, the verifiers that confer rights within it, and its
 * operation records, which are never evicted and stay readable after the session ends. The operation map is guarded by
 * this object's monitor.
 */
public final class HostSession {

    private final String id;
    private final ClusterHandle handle;
    private final Verifier verifier;
    private final Verifier recovery;
    private final Map<String, OperationRecord> operations = new LinkedHashMap<>();
    /** Every fault handle this session armed, by rule id, kept after a disarm so a stale handle can still be read. Guarded by this monitor. */
    private final Map<String, FaultHandle> faults = new LinkedHashMap<>();
    private final AtomicInteger subscriptions = new AtomicInteger();
    /** Rules with a fault command in flight: the conflict boundary of a fault is its rule id. Guarded by this monitor. */
    private final Set<String> faultsInFlight = new LinkedHashSet<>();
    /** A disarm of every rule is in flight: it conflicts with every other fault command. Guarded by this monitor. */
    private boolean faultsAllInFlight;
    /** Rules whose last command ended with an unknown effect; held until the session ends. Guarded by this monitor. */
    private final Set<String> unresolvedFaults = new LinkedHashSet<>();
    /** The rule ids whose current arming is a hold rule (a request hold or a response hold): only these have a hold to release. */
    private final Set<String> holdRules = new LinkedHashSet<>();
    /**
     * The connection rules armed through the connection family, by rule id, kept after a disarm (the state says which). They are
     * not in {@link #faults}: a connection rule has no handle (no request, so no match and no application to count), and its
     * ledger is its own. Guarded by this monitor.
     */
    private final Map<String, ConnectionEntry> connectionRules = new LinkedHashMap<>();
    private volatile boolean ended;
    /** The key of the lifecycle command in flight, or null: the session's lifecycle conflict boundary. Guarded by this monitor. */
    private String lifecycleInFlight;
    /** A lifecycle command ended with an unknown effect and no later one has succeeded. Guarded by this monitor. */
    private boolean unresolved;

    HostSession(String id, ClusterHandle handle, Verifier verifier, Verifier recovery) {
        this.id = id;
        this.handle = handle;
        this.verifier = verifier;
        this.recovery = recovery;
    }

    public String id() {
        return id;
    }

    public ClusterHandle handle() {
        return handle;
    }

    Verifier verifier() {
        return verifier;
    }

    /** The registered read-only recovery verifier, or null. It reads only the retained terminal close or finish operation of an ended session (HostCore.operationOfSessionOrRecovery). */
    Verifier recovery() {
        return recovery;
    }

    Set<String> faultsInFlight() {
        return faultsInFlight;
    }

    boolean faultsAllInFlight() {
        return faultsAllInFlight;
    }

    void faultsAllInFlight(boolean value) {
        faultsAllInFlight = value;
    }

    Set<String> unresolvedFaults() {
        return unresolvedFaults;
    }

    Set<String> holdRules() {
        return holdRules;
    }

    Map<String, FaultHandle> faults() {
        return faults;
    }

    Map<String, ConnectionEntry> connectionRules() {
        return connectionRules;
    }

    /** One connection rule as the host's ledger knows it: the rule, the cursor of its RuleArmed (when observed) and whether it was disarmed. */
    static final class ConnectionEntry {
        private final studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule;
        private final java.util.OptionalLong cursor;
        private final studio.goodlabs.kafka.kestrel.application.port.in.ConnectionRuleHandle handle;
        private boolean disarmed;

        ConnectionEntry(
                studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule, java.util.OptionalLong cursor,
                studio.goodlabs.kafka.kestrel.application.port.in.ConnectionRuleHandle handle) {
            this.rule = rule;
            this.cursor = cursor;
            this.handle = handle;
        }

        /** The tracked lifecycle's handle of the rule: the one that disarms it. */
        studio.goodlabs.kafka.kestrel.application.port.in.ConnectionRuleHandle handle() {
            return handle;
        }

        studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule() {
            return rule;
        }

        java.util.OptionalLong cursor() {
            return cursor;
        }

        boolean disarmed() {
            return disarmed;
        }

        void disarmed(boolean value) {
            disarmed = value;
        }
    }

    Map<String, OperationRecord> operations() {
        return operations;
    }

    String lifecycleInFlight() {
        return lifecycleInFlight;
    }

    void lifecycleInFlight(String key) {
        lifecycleInFlight = key;
    }

    boolean unresolved() {
        return unresolved;
    }

    void unresolved(boolean value) {
        unresolved = value;
    }

    public boolean ended() {
        return ended;
    }

    void markEnded() {
        ended = true;
    }

    /** Admits one more concurrent subscription, or says it may not. */
    public boolean admitSubscription(int max) {
        while (true) {
            int current = subscriptions.get();
            if (current >= max) {
                return false;
            }
            if (subscriptions.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    public void releaseSubscription() {
        subscriptions.decrementAndGet();
    }
}
