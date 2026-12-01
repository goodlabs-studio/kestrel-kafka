// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** One run owns every engine-created actor, including nested branches and restoration. */
final class RunActors {
    enum Role { WORK, RESTORATION }
    enum State { NEW, REGISTERED, RUNNING, EXITED, START_FAILED }

    private final List<Actor> actors = new ArrayList<>();
    private boolean workSealed;
    private boolean restorationSealed;

    final class Actor {
        final Role role;
        final Thread thread;
        private final RunActors owner = RunActors.this;
        private volatile State state = State.NEW;

        private Actor(Role role, String name, Runnable body) {
            this.role = role;
            thread = new Thread(() -> {
                state = State.RUNNING;
                try {
                    body.run();
                } finally {
                    state = State.EXITED;
                }
            }, name);
            thread.setDaemon(true);
        }

        State state() { return state; }
    }

    Actor create(Role role, String name, Runnable body) {
        return new Actor(role, name, body);
    }

    /** Register the entire batch before any actor can create a descendant. Seal and launch are mutually exclusive. */
    synchronized void start(List<Actor> batch) {
        var unique = new java.util.HashSet<Actor>();
        for (Actor actor : batch) {
            if (actor.owner != this || !unique.add(actor) || actor.state != State.NEW || sealed(actor.role)) {
                throw new IllegalStateException("cannot start actor " + actor.thread.getName() + " in state " + actor.state);
            }
        }
        for (Actor actor : batch) {
            actor.state = State.REGISTERED;
            actors.add(actor);
        }
        int started = 0;
        try {
            for (Actor actor : batch) {
                actor.thread.start();
                started++;
            }
        } finally {
            // On partial launch failure, retain the actors that actually started for cancellation.
            for (int i = started; i < batch.size(); i++) batch.get(i).state = State.START_FAILED;
        }
    }

    synchronized boolean sealed(Role role) { return role == Role.WORK ? workSealed : restorationSealed; }

    synchronized List<Actor> snapshot() { return List.copyOf(actors); }

    /** Atomically prevent further launches, then interrupt all registered live actors. */
    List<Actor> requestStop(Role role) {
        List<Actor> owned;
        synchronized (this) {
            if (role == Role.WORK) workSealed = true;
            else restorationSealed = true;
            owned = actors.stream().filter(a -> a.role == role).toList();
        }
        for (Actor actor : owned) if (actor.thread.isAlive()) actor.thread.interrupt();
        return owned;
    }

    /** Join all actors of the sealed role against one real watchdog. */
    List<String> stop(Role role, Duration timeout) {
        List<Actor> owned = requestStop(role);
        long start = System.nanoTime();
        long budget = timeout.toNanos();
        boolean interrupted = Thread.interrupted();
        try {
            for (Actor actor : owned) {
                while (actor.thread.isAlive()) {
                    long left = budget - (System.nanoTime() - start);
                    if (left <= 0) break;
                    try {
                        TimeUnit.NANOSECONDS.timedJoin(actor.thread, left);
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
        return owned.stream().filter(a -> a.thread.isAlive()).map(a -> a.thread.getName()).sorted().toList();
    }
}
