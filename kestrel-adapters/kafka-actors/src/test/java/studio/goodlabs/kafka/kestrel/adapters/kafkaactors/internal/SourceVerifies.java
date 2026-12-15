// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.junit.jupiter.api.extension.ExtendWith;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;

/**
 * Marks a contract test as the source verification of operation kinds: the test runs {@link KafkaActorSession} against a fake peer,
 * and asserts the kind's effect on that peer and the receipt the session reports. {@link SourceVerificationTest} reads these marks to
 * fail by name for an admitted kind that no test claims. A mark states which kinds a test exercises; it is not itself a result, and it
 * says nothing about admission or about qualification of a distributed artifact. When the marked test passes, {@link SourceVerificationRecorder}
 * records the kinds as evidence for the qualification report; a test that fails or is skipped records nothing.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
@ExtendWith(SourceVerificationRecorder.class)
@interface SourceVerifies {
    Class<? extends ActorWorkload.Action>[] value();
}
