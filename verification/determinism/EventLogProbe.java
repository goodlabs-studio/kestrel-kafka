// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;



import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Flow;

import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

// Explicit close calls are the stimulus under test; try-with-resources is the cleanup fallback.
@SuppressWarnings("try")
public class EventLogProbe {
    private static void assertEquals(Object expected, Object actual) {
        if (!expected.equals(actual)) throw new AssertionError("expected " + expected + " but was " + actual);
    }
    public static void main(String[] args) {
        var test = new EventLogProbe();
        int failures = 0;
        for (var method : List.<Runnable>of(test::livePositionIsFixedSeparatelyAtEachSubscription,
                test::closeDuringSubscriptionCannotOvertakeTheSubscriptionCallback,
                test::invalidDemandCannotOvertakeAnActiveEventCallback, test::rejectedFactoryDoesNotConsumeSequence,
                test::lateRegistrationIsRefused, test::brokenTerminalSubscriberDoesNotPreventDrain)) {
            try { method.run(); System.out.println("PASS"); }
            catch (AssertionError e) { failures++; System.out.println("FAIL: " + e.getMessage()); }
        }
        if (failures != 0) System.exit(1);
    }
    private static EventLog log() {
        return new EventLog(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC), Runnable::run, 8);
    }

    private static void record(EventLog log) {
        log.record((id, seq, time) -> new ScenarioEvent.RuleArmed(id, seq, time, new RuleId("r"), Optional.empty()));
    }

    private static class Subscriber implements Flow.Subscriber<ScenarioEvent> {
        final List<String> trace = new ArrayList<>();
        Flow.Subscription subscription;

        @Override
        public void onSubscribe(Flow.Subscription s) {
            subscription = s;
            s.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(ScenarioEvent event) {
            trace.add("event:" + event.sequence());
        }

        @Override
        public void onError(Throwable error) {
            trace.add("error:" + error.getClass().getSimpleName());
        }

        @Override
        public void onComplete() {
            trace.add("complete");
        }
    }

    void livePositionIsFixedSeparatelyAtEachSubscription() {
        try (EventLog log = log()) {
            var publisher = log.events(ReplayPosition.live());
            record(log);
            var first = new Subscriber();
            publisher.subscribe(first);
            record(log);
            var second = new Subscriber();
            publisher.subscribe(second);
            record(log);
            log.close();
            assertEquals(List.of("event:2", "event:3", "complete"), first.trace);
            assertEquals(List.of("event:3", "complete"), second.trace);
        }
    }

    void closeDuringSubscriptionCannotOvertakeTheSubscriptionCallback() {
        try (EventLog log = log()) {
            var subscriber = new Subscriber() {
                @Override
                public void onSubscribe(Flow.Subscription s) {
                    trace.add("subscribe:start");
                    log.close();
                    trace.add("subscribe:end");
                }
            };
            log.events(ReplayPosition.live()).subscribe(subscriber);
            assertEquals(List.of("subscribe:start", "subscribe:end", "complete"), subscriber.trace);
        }
    }

    void rejectedFactoryDoesNotConsumeSequence() {
        try (EventLog log = log()) {
            var subscriber = new Subscriber();
            log.events(ReplayPosition.live()).subscribe(subscriber);
            try { log.record((id, seq, time) -> { throw new IllegalArgumentException("reject"); }); }
            catch (IllegalArgumentException expected) { }
            record(log);
            log.close();
            assertEquals(List.of("event:1", "complete"), subscriber.trace);
        }
    }

    void lateRegistrationIsRefused() {
        try (EventLog log = log()) {
            var publisher = log.events(ReplayPosition.live());
            log.close();
            var subscriber = new Subscriber();
            publisher.subscribe(subscriber);
            assertEquals(List.of("error:Closed"), subscriber.trace);
        }
    }

    void brokenTerminalSubscriberDoesNotPreventDrain() {
        try (EventLog log = log()) {
            log.events(ReplayPosition.live()).subscribe(new Subscriber() {
                @Override public void onComplete() { throw new IllegalStateException("broken subscriber"); }
            });
            var good = new Subscriber();
            log.events(ReplayPosition.live()).subscribe(good);
            record(log);
            log.close();
            assertEquals(List.of("event:1", "complete"), good.trace);
        }
    }

    void invalidDemandCannotOvertakeAnActiveEventCallback() {
        try (EventLog log = log()) {
            var subscriber = new Subscriber() {
                @Override
                public void onNext(ScenarioEvent event) {
                    trace.add("next:start");
                    subscription.request(0);
                    trace.add("next:end");
                }
            };
            log.events(ReplayPosition.live()).subscribe(subscriber);
            record(log);
            log.close();
            assertEquals(List.of("next:start", "next:end", "error:IllegalArgumentException"), subscriber.trace);
        }
    }
}
