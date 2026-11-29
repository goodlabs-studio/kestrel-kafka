package studio.goodlabs.kafka.kestrel.contract;

/**
 * What a backend that runs inside the test (a double) can say about its own observation: that it has nothing more to deliver. A
 * subscriber waiting for an event that a flawed double never records ends its wait the moment that is established, instead of
 * after a real-time bound: absence is concluded over concluded evidence, not over a silence that has lasted long enough.
 *
 * <p>A backend that cannot say so (a real one, whose recording is out of process) does not implement this, and its waits keep their
 * bound, which only ever ends a test.
 */
public interface ObservationConclusion {

    /**
     * True only if no subscription will receive anything more unless something new is stimulated: nothing deliverable is waiting
     * on a subscriber's demand and no work that could record more (a real timer still running, a delivery still on its way) is
     * outstanding. A bound on a clock the test controls does not count: it fires only when a client advances that clock. A subscription that is stuck, because an event it needs was never recorded, has nothing more to receive, and
     * that is what a flawed double that loses an event looks like.
     */
    boolean concluded();

    /** Calls {@code listener} whenever {@link #concluded} may have become true. The returned handle stops it. */
    AutoCloseable onPossibleConclusion(Runnable listener);
}
