package studio.goodlabs.kafka.kestrel.bootstrap;

import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ResourceScope;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The backends available to this process, looked up by name, and the owner of everything started
 * through them (ADR-0014). Discovery lives here, not in the core.
 *
 * <p><b>Ownership.</b> Every session a backend created through this registry starts, and every
 * resource a provider hands to its {@link ResourceScope}, belongs to the registry until it is
 * released. {@link #close()} is the normal, explicit shutdown: it stops new work, closes every
 * session (the one under a {@code ClusterHandle} included, whose ports then throw
 * {@code BackendError.Closed}), waits a bounded time for what is in flight, then closes the
 * resources, the last handed over first. Two registries own nothing in common: closing one cannot
 * touch the other's sessions.
 *
 * <p><b>Shutdown races.</b> A session being started while shutdown begins is closed by the
 * registry when it comes back and its start fails with {@code BackendError.Closed}, so none
 * escapes. A scenario running when shutdown begins has its session closed and can no longer end as
 * a pass or a failure: it is {@code Cancelled} (or an infrastructure error). The registry's lock
 * guards its own state only and is never held while a backend, a runner or a workload runs.
 *
 * <p>A close that could not release everything throws {@link RegistryShutdownException}, keeps
 * ownership of what is left, and can be called again. Do not close the registry from inside a
 * scenario it is running: the run is waited for.
 */
public final class BackendRegistry implements AutoCloseable {

    /** How long {@link #close()} waits for work in flight before reporting it. */
    public static final Duration DEFAULT_SHUTDOWN_BOUND = Duration.ofSeconds(10);

    private enum State {
        OPEN,
        CLOSING,
        CLOSED
    }

    private final Map<String, BackendProvider> providers;
    private final Duration shutdownBound;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private State state = State.OPEN;
    private Thread closer;
    private int starting;
    private int running;
    private final Set<OwnedSession> sessions = new LinkedHashSet<>();
    private final Deque<AutoCloseable> resources = new ArrayDeque<>();

    private BackendRegistry(Map<String, BackendProvider> providers, Duration shutdownBound) {
        this.providers = providers;
        this.shutdownBound = shutdownBound;
    }

    /** Finds every {@link BackendProvider} on the classpath through {@link ServiceLoader}. */
    public static BackendRegistry discover() {
        return of(ServiceLoader.load(BackendProvider.class));
    }

    /** A registry over exactly these providers. Duplicate names are rejected. */
    public static BackendRegistry of(Iterable<? extends BackendProvider> found) {
        return of(found, DEFAULT_SHUTDOWN_BOUND);
    }

    /** As {@link #of(Iterable)}, with the bound {@link #close()} waits for work in flight. */
    public static BackendRegistry of(Iterable<? extends BackendProvider> found, Duration shutdownBound) {
        if (shutdownBound.isNegative() || shutdownBound.isZero()) {
            throw new IllegalArgumentException("the shutdown bound must be positive: " + shutdownBound);
        }
        Map<String, BackendProvider> byName = new LinkedHashMap<>();
        for (BackendProvider provider : found) {
            BackendProvider previous = byName.put(provider.name(), provider);
            if (previous != null) {
                throw new IllegalStateException("two backends are registered under the name '" + provider.name()
                        + "': " + previous.getClass().getName() + " and " + provider.getClass().getName());
            }
        }
        return new BackendRegistry(byName, shutdownBound);
    }

    public Set<String> names() {
        return new TreeSet<>(providers.keySet());
    }

    /**
     * A backend whose sessions this registry owns.
     *
     * @throws IllegalArgumentException if no backend has that name; the message lists the available ones
     * @throws BackendError.Closed if the registry is closed
     */
    public ClusterBackend create(String name, Map<String, String> config) {
        BackendProvider provider = providers.get(name);
        if (provider == null) {
            throw new IllegalArgumentException("no backend named '" + name + "'; available: " + names());
        }
        requireOpen("create the backend '" + name + "'");
        return new OwnedBackend(this, provider.create(config, new Scope()));
    }

    /** True once {@link #close()} has begun: nothing new can start, and nothing running can pass. */
    public boolean isClosed() {
        lock.lock();
        try {
            return state != State.OPEN;
        } finally {
            lock.unlock();
        }
    }

    // --- ownership, used by the wrappers of this package ---

    private final class Scope implements ResourceScope {
        @Override
        public <T extends AutoCloseable> T own(T resource) {
            lock.lock();
            try {
                if (state == State.OPEN) {
                    resources.push(resource);
                    return resource;
                }
            } finally {
                lock.unlock();
            }
            BackendError.Closed refused =
                    new BackendError.Closed("the registry is closed, so it cannot take ownership of " + resource);
            try {
                resource.close();
            } catch (Exception e) {
                refused.addSuppressed(e);
            }
            throw refused;
        }
    }

    private void requireOpen(String what) {
        lock.lock();
        try {
            if (state != State.OPEN) {
                throw new BackendError.Closed("the registry is closed, so it cannot " + what);
            }
        } finally {
            lock.unlock();
        }
    }

    /** A session is about to be started. Refused once shutdown has begun. */
    void beginStart() {
        lock.lock();
        try {
            if (state != State.OPEN) {
                throw new BackendError.Closed("the registry is closed, so it cannot start a cluster");
            }
            starting++;
        } finally {
            lock.unlock();
        }
    }

    void abortStart() {
        lock.lock();
        try {
            starting--;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * A session came back from its backend. It is owned from here on, unless shutdown began while
     * it was being started: then the registry releases it and the start fails, so it cannot escape.
     * One that cannot be released stays owned, for the next close to retry.
     */
    OwnedSession admit(OwnedSession session) {
        boolean open;
        lock.lock();
        try {
            starting--;
            open = state == State.OPEN;
            // Owned even when refused below, so a release that fails is retried by a later close.
            sessions.add(session);
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        if (open) {
            return session;
        }
        BackendError.Closed refused =
                new BackendError.Closed("the registry began closing while the cluster was being started");
        try {
            session.close();
        } catch (RuntimeException e) {
            refused.addSuppressed(e);
        }
        throw refused;
    }

    void release(OwnedSession session) {
        lock.lock();
        try {
            sessions.remove(session);
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** Scenario runs started through this registry are counted, so shutdown knows what to wait for. */
    ExecuteScenario track(ExecuteScenario inner) {
        return scenario -> {
            lock.lock();
            try {
                if (state != State.OPEN) {
                    return new ScenarioResult(
                            new ScenarioOutcome.InfrastructureError(
                                    "the registry is closed, so the scenario was not started"),
                            Optional.empty());
                }
                running++;
            } finally {
                lock.unlock();
            }
            ScenarioResult result;
            boolean closedWhileRunning;
            try {
                result = inner.run(scenario);
            } finally {
                lock.lock();
                try {
                    closedWhileRunning = state != State.OPEN;
                    running--;
                    changed.signalAll();
                } finally {
                    lock.unlock();
                }
            }
            ScenarioOutcome outcome = result.outcome();
            boolean decided = outcome instanceof ScenarioOutcome.Passed
                    || outcome instanceof ScenarioOutcome.Failed
                    || outcome instanceof ScenarioOutcome.Invalid;
            if (closedWhileRunning && decided) {
                // Its cluster was closed under it, so what it concluded cannot be trusted either way.
                return new ScenarioResult(
                        new ScenarioOutcome.Cancelled(
                                "the registry was closed while the scenario was running; it would have ended as "
                                        + outcome.getClass().getSimpleName()),
                        result.selection());
            }
            return result;
        };
    }

    // --- shutdown ---

    /**
     * Shuts the registry down, as described on the class. Idempotent once it has succeeded.
     *
     * @throws RegistryShutdownException if something could not be released; it stays owned and a later
     *     call retries it
     */
    @Override
    public void close() {
        long deadline = System.nanoTime() + shutdownBound.toNanos();
        List<OwnedSession> toClose;
        lock.lock();
        try {
            while (true) {
                if (state == State.CLOSED) {
                    return;
                }
                if (closer == null) {
                    break;
                }
                long left = deadline - System.nanoTime();
                if (left <= 0) {
                    throw new RegistryShutdownException("another thread is closing the registry and did not finish within "
                            + shutdownBound);
                }
                try {
                    changed.awaitNanos(left);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RegistryShutdownException("interrupted while another thread was closing the registry");
                }
            }
            closer = Thread.currentThread();
            state = State.CLOSING;
            toClose = new ArrayList<>(sessions);
        } finally {
            lock.unlock();
        }

        List<Throwable> problems = new ArrayList<>();
        try {
            for (OwnedSession session : toClose) {
                try {
                    session.close();
                } catch (RuntimeException e) {
                    problems.add(e);
                }
            }
            drain(deadline, problems);
            closeResources(problems);
        } finally {
            lock.lock();
            try {
                boolean clean = problems.isEmpty()
                        && sessions.isEmpty()
                        && starting == 0
                        && running == 0
                        && resources.isEmpty();
                if (clean) {
                    state = State.CLOSED;
                }
                closer = null;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
        }
        if (!problems.isEmpty()) {
            RegistryShutdownException failure = new RegistryShutdownException(
                    "the registry could not release everything it owns (" + problems.size()
                            + " problem(s)); what is left is still owned, so closing again retries it");
            problems.forEach(failure::addSuppressed);
            throw failure;
        }
    }

    /** Waits, bounded, for starts and runs that were in flight when shutdown began. */
    private void drain(long deadline, List<Throwable> problems) {
        lock.lock();
        try {
            while (starting > 0 || running > 0) {
                long left = deadline - System.nanoTime();
                if (left <= 0) {
                    problems.add(new IllegalStateException(starting + " start(s) and " + running
                            + " scenario run(s) did not finish within " + shutdownBound));
                    return;
                }
                try {
                    changed.awaitNanos(left);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    problems.add(e);
                    return;
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /** The resources of providers, the last handed over first; one that fails to close stays owned. */
    private void closeResources(List<Throwable> problems) {
        List<AutoCloseable> failed = new ArrayList<>();
        while (true) {
            AutoCloseable resource;
            lock.lock();
            try {
                resource = resources.poll();
            } finally {
                lock.unlock();
            }
            if (resource == null) {
                break;
            }
            try {
                resource.close();
            } catch (Exception e) {
                problems.add(e);
                failed.add(resource);
            }
        }
        lock.lock();
        try {
            // Back in their original order, so a retry still closes the last handed over first.
            for (int i = failed.size() - 1; i >= 0; i--) {
                resources.push(failed.get(i));
            }
        } finally {
            lock.unlock();
        }
    }
}
