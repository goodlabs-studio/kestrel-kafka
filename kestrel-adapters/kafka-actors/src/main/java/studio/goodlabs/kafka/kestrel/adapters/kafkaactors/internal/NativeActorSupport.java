// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.util.Optional;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Pure, conservative admission for the actual native implementation, not receipt vocabulary. */
public final class NativeActorSupport {
    private NativeActorSupport() {}

    public static Optional<String> unsupported(PortableScenario definition, ExecutionTarget target) {
        if (definition.actorWorkload().isEmpty()) return Optional.of("native adapter requires an actor plan");
        if (!target.security().orElse(definition.scenario().cluster().security()).isNone()) return Optional.of("native adapter currently supports plaintext only");
        var plan = definition.actorWorkload().orElseThrow();
        if (!plan.interventionCheckpoints().isEmpty() || !definition.externalBarriers().isEmpty())
            return Optional.of("external interventions and barriers need explicit consumer control");
        for (var a : plan.actors()) {
            if (a.role() != Role.PRODUCER && a.role() != Role.IDEMPOTENT_PRODUCER && a.role() != Role.DIRECT_CONSUMER
                    && a.role() != Role.WIRE)
                return Optional.of("unsupported native actor role: " + a.role());
            // franz-go-specific overhead, minimum refresh age, first-EOF recovery and explicit delivery
            // semantics cannot be silently translated into the Java client's different controls.
            if (a.producerProfile().isPresent() || a.metadataMinAgeMillis() != 0 || a.retryFirstReadEof()
                    || a.idempotentDeliveryMillis() != 0)
                return Optional.of("unsupported native producer profile: " + a.id());
            if (a.role() == Role.IDEMPOTENT_PRODUCER && a.maxInflight() > 5)
                return Optional.of("Java idempotent producer requires at most five in-flight requests");
        }
        for (int i = 0; i < plan.actions().size(); i++) {
            var a = plan.actions().get(i);
            if (!supports(a)) return Optional.of("unsupported native action " + (i+1) + ": " + a.getClass().getSimpleName());
        }
        return Optional.empty();
    }

    private static boolean supports(Action a) {
        // A KafkaProducer metadata-cache read is not the declared explicit named Metadata exchange.
        // In particular, do not substitute partitionsFor for that action.
        if (a instanceof Produce p) return p.records().stream().allMatch(NativeActorSupport::fixed);
        if (a instanceof QueueProduce p) return p.records().stream().allMatch(NativeActorSupport::fixed);
        if (a instanceof ProduceAttempt p) return fixed(p.record()) && p.retryMillis() == 0
                && p.outcome() != AttemptOutcome.ERROR_CODES && p.outcome() != AttemptOutcome.CLIENT_FAILURE;
        // Exact wire: only the stated, unretried FindCoordinator v4 batch is executed over a plain socket.
        if (a instanceof LookupCoordinator l) return l.version() == 4 && !l.retryRetriable();
        if (a instanceof OpenDirectConsumer d) return d.metadataMinAgeMillis() == 0;
        if (a instanceof PollRecords p) return p.expectedError() == 0 && p.errorPolicy() == PollErrors.STRICT;
        if (a instanceof PollNative p) return !p.tolerateErrors();
        return a instanceof Open || a instanceof Close || a instanceof Checkpoint || a instanceof AwaitAcks
                || a instanceof NoAcks || a instanceof Readback || a instanceof ReadValuesWindow
                || a instanceof NoCommittedRecords || a instanceof NativeListOffset || a instanceof SetFetchPaused
                || a instanceof WaitInterval;
    }

    private static boolean fixed(studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Record r) {
        return r.partition() instanceof Fixed;
    }
}
