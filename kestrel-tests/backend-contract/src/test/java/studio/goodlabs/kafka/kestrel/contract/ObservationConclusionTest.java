package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;

/**
 * An observation wait ends early only for a double that was explicitly made conclusive, and only for the arrival of an event. A
 * correct double that is merely idle keeps waiting for what another actor is about to cause; the wait for the subscription to end
 * is not a wait for an event; and a registration made with the backend does not outlive its subscription.
 */
class ObservationConclusionTest {

    private static final Duration WATCHDOG = Duration.ofSeconds(10);
    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));

    private final java.util.List<Thread> threads = new java.util.concurrent.CopyOnWriteArrayList<>();

    @AfterEach
    void noThreadOutlivesTheTest() throws InterruptedException {
        for (Thread thread : threads) {
            thread.interrupt();
            thread.join(WATCHDOG.toMillis());
            assertThat(thread.isAlive()).as("%s ended", thread.getName()).isFalse();
        }
    }

    private Thread start(String name, Runnable body) {
        Thread thread = new Thread(body, name);
        threads.add(thread);
        thread.start();
        return thread;
    }

    private static void awaitBlocked(Thread thread) {
        long deadline = System.nanoTime() + WATCHDOG.toNanos();
        while (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING) {
            if (!thread.isAlive() || System.nanoTime() > deadline) {
                throw new AssertionError(thread.getName() + " was expected to be blocked in a wait; it is " + thread.getState());
            }
            Thread.onSpinWait();
        }
    }

    private static ObservingBackend flawless() {
        return new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 64, ObservingBackend.Flaw.NONE);
    }

    /**
     * A double that is only idle waits for what another actor is about to cause: the wait is still blocked while nothing is
     * recorded, and ends with the event when it is. (A double that concluded whenever it was idle would have returned empty at once.)
     */
    @Test
    void aFlawlessDoubleThatIsIdleKeepsWaitingAndSeesTheEventAnotherActorCauses() throws Exception {
        ObservingBackend backend = flawless();
        try (ClusterSession session = backend.start(SPEC)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            AtomicReference<Optional<ScenarioEvent.RequestObserved>> found = new AtomicReference<>();
            Thread waiter = start("waiter", () -> found.set(probe.awaitFirst(ScenarioEvent.RequestObserved.class, WATCHDOG)));
            awaitBlocked(waiter);
            assertThat(waiter.isAlive()).as("idle is not completion: the wait goes on").isTrue();

            backend.traffic().sendRequest(session); // the other actor's stimulus
            waiter.join(WATCHDOG.toMillis());
            assertThat(waiter.isAlive()).isFalse();
            assertThat(found.get()).as("the late event is seen").isPresent();
        }
    }

    /** A virtual bound that a client is about to advance is not outstanding work of the double either: the wait on a correct double goes on. */
    @Test
    void aFlawlessDoubleOnAControlledClockDoesNotConcludeWhileAClientCouldStillAdvanceIt() throws Exception {
        studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time = new studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource();
        ObservingBackend backend = flawless().withVirtualTime(time);
        try (ClusterSession session = backend.start(SPEC)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            AtomicReference<Optional<ScenarioEvent.RequestObserved>> found = new AtomicReference<>();
            Thread waiter = start("waiter", () -> found.set(probe.awaitFirst(ScenarioEvent.RequestObserved.class, WATCHDOG)));
            awaitBlocked(waiter);

            backend.traffic().sendRequest(session);
            waiter.join(WATCHDOG.toMillis());
            assertThat(found.get()).isPresent();
        }
        backend.assertNoOutstandingVirtualWork();
    }

    /** A double with a deliberate flaw, driven by one thread, ends the wait for an event that was never recorded at once. */
    @Test
    void aFlawedDoubleEndsAWaitForAnEventItNeverRecordedAtOnce() throws Exception {
        ObservingBackend backend = flawless().withConclusiveObservation();
        try (ClusterSession session = backend.start(SPEC)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            AtomicReference<Optional<ScenarioEvent.RequestObserved>> found = new AtomicReference<>();
            Thread waiter = start("waiter", () -> found.set(probe.awaitFirst(ScenarioEvent.RequestObserved.class, WATCHDOG)));
            waiter.join(WATCHDOG.toMillis() / 2);
            assertThat(waiter.isAlive()).as("returned without waiting out its bound").isFalse();
            assertThat(found.get()).isEmpty();
        }
    }

    /** Waiting for the stream to end is not waiting for an event: an idle conclusive double does not end it. */
    @Test
    void theWaitForTheStreamToEndIsNotEndedByIdleness() throws Exception {
        ObservingBackend backend = flawless().withConclusiveObservation();
        ClusterSession session = backend.start(SPEC);
        ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
        AtomicReference<Boolean> ended = new AtomicReference<>();
        Thread waiter = start("waiter", () -> ended.set(probe.awaitEnd(WATCHDOG)));
        awaitBlocked(waiter);
        assertThat(waiter.isAlive()).as("nothing has ended the stream yet").isTrue();

        session.close();
        waiter.join(WATCHDOG.toMillis());
        assertThat(waiter.isAlive()).isFalse();
        assertThat(ended.get()).as("the stream ended with the session").isTrue();
    }

    /** The probe gives its registration back when its stream ends: the session keeps no listener of an ended subscription. */
    @Test
    void aRegistrationWithTheBackendIsReleasedWhenTheStreamEnds() throws Exception {
        ObservingBackend backend = flawless().withConclusiveObservation();
        ClusterSession real = backend.start(SPEC);
        AtomicInteger registered = new AtomicInteger();
        AtomicInteger released = new AtomicInteger();
        ClusterSession spy = (ClusterSession) Proxy.newProxyInstance(
                ClusterSession.class.getClassLoader(), new Class<?>[] {ClusterSession.class, ObservationConclusion.class},
                (proxy, method, args) -> {
                    try {
                        Object result = method.invoke(real, args);
                        if (method.getName().equals("onPossibleConclusion")) {
                            registered.incrementAndGet();
                            AutoCloseable handle = (AutoCloseable) result;
                            return (AutoCloseable) () -> {
                                released.incrementAndGet();
                                handle.close();
                            };
                        }
                        return result;
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        ObservationProbe probe = ObservationProbe.subscribe(spy, ReplayPosition.live());
        assertThat(registered.get()).isEqualTo(1);
        assertThat(released.get()).as("still subscribed").isZero();

        real.close();
        assertThat(probe.awaitEnd(WATCHDOG)).isTrue();
        assertThat(released.get()).as("released once the stream ended").isEqualTo(1);
    }
}
