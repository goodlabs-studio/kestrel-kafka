package studio.goodlabs.kafka.kestrel.contract;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The work a double has begun that can still record something, counted so that a conclusion ({@link ObservationConclusion}) can say
 * none is outstanding. A closed session abandons all of it at once, and a task that was already running when it did (a
 * {@link java.util.Timer} cannot interrupt one) still finishes afterwards: that finish must not take the count below zero, which
 * would leave "none outstanding" false for good.
 */
final class OutstandingWork {

    private final AtomicInteger count = new AtomicInteger();

    /** Work has begun. */
    void begin() {
        count.incrementAndGet();
    }

    /** One piece of work has finished, whether or not the session abandoned it before. */
    void finish() {
        count.updateAndGet(outstanding -> Math.max(0, outstanding - 1));
    }

    /** The session closed: nothing it began can record anything any more. */
    void abandonAll() {
        count.set(0);
    }

    boolean none() {
        return count.get() == 0;
    }
}
