package studio.goodlabs.kafka.kestrel.contract;

/**
 * What a double that is driven by one test thread can say about its own observation: that nothing more will be delivered. A wait for
 * an event that is not there ends at once when it does, instead of after a real-time bound.
 *
 * <p>This is an explicit, narrow claim and not a property of any backend that happens to be idle. A backend that is idle is not a
 * backend whose stimulus is complete: another thread can be about to release a request, advance a controlled clock or close the
 * session. So a backend implements it only for an arrangement in which the stimulus of every wait is made by the waiting thread
 * and has returned before the wait (a double with a deliberate flaw in a contract self-test, which can only fail the contract
 * sooner this way), and a correct backend, a real one, or one that another actor drives, never concludes early: its waits keep
 * their bound, which only ever ends a test. Only waits for the arrival of an event use it; waits for the subscription to be
 * established or to end do not.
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
