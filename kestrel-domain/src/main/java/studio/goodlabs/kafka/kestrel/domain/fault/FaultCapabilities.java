// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;

/**
 * The capabilities a backend must provide to honor a {@link FaultRule}. Whether a fault can
 * be honored depends on the request phase, the Kafka API, the action, and for an error the
 * error code, so a rule needs a qualified capability and not just "supports faults". For
 * example, a backend may disconnect after applying a Produce but not a Fetch, and answer
 * {@code REQUEST_TIMED_OUT} after applying a Produce but not {@code NOT_LEADER_OR_FOLLOWER}.
 *
 * <p>The ids are exact strings; a backend advertises each one it can honor:
 *
 * <pre>
 *   fault.arming                                  every rule
 *   fault.&lt;phase&gt;.error.&lt;api&gt;.&lt;error&gt;          answer with an error
 *   fault.&lt;phase&gt;.disconnect.&lt;api&gt;                disconnect the connection
 *   fault.&lt;phase&gt;.mutation.&lt;api&gt;.&lt;kind&gt;          apply a cluster mutation when a request matches
 *   fault.&lt;phase&gt;.reset.&lt;api&gt;                     reset (RST) the connection instead of an orderly close
 *   fault.observe.&lt;api&gt;                         count and record a match, apply nothing
 *   fault.before-apply.hold.&lt;api&gt;.signal       hold the request before it is applied, release on signal
 *   fault.before-send.withhold.&lt;api&gt;.signal    withhold the genuine response, release on signal
 *   fault.before-apply.hold.&lt;api&gt;.bound       hold, released after a bound (also on signal); withhold likewise at before-send
 *   fault.match.&lt;api&gt;.group                     the rule selects requests by consumer group
 *   fault.match.&lt;api&gt;.pending                   the rule also acts on a request already pending when it was armed (a parked Fetch)
 * </pre>
 *
 * <p>{@code <phase>} is the kebab-case {@link RequestPhase}. {@code <api>} is
 * {@code api-N} and {@code <error>} is {@code code-N} (or {@code code-negN} for a negative
 * code), where N is the numeric Kafka id. <b>The numeric id is canonical.</b> Names such as
 * {@code Produce} or {@code REQUEST_TIMED_OUT} come from a registry that grows, and an id
 * built from a name would change when a name is added even though the Kafka API and error
 * are the same; the names are for display only. For example, an after-apply
 * {@code REQUEST_TIMED_OUT} on Produce is
 * {@code fault.after-apply-before-response.error.api-0.code-7}.
 *
 * <p>A mutation applied <em>because a request matched</em> is a different operation from a
 * standalone one issued through the cluster mutation port, so a rule needs only its own
 * {@code fault.<phase>.mutation...} id, not {@code cluster.mutation} or
 * {@code cluster.mutation.<kind>}. A backend may support either without the other.
 *
 * <p>An action with no mapping here is an error, not a rule that needs only {@code fault.arming}:
 * {@link #required} throws, and {@code FaultCapabilitiesTest} fails the build for a new action that has
 * no sample or maps to nothing beyond arming.
 */
public final class FaultCapabilities {

    private FaultCapabilities() {}

    private static final Set<Integer> NAMES_TOPICS = Set.of(3, 19, 20, 37);

    public static Set<CapabilityId> required(FaultRule rule) {
        Set<CapabilityId> required = new LinkedHashSet<>();
        required.add(CoreCapabilities.FAULT_ARMING);

        String prefix = "fault." + kebab(rule.phase().name()) + ".";
        String api = "api-" + rule.selector().api().value();
        if (rule.selector().group().isPresent()) {
            required.add(id("fault.match." + api + ".group"));
        }
        // The serving broker is a predicate of its own: a backend that cannot select it is refused, never left to match every broker.
        if (rule.selector().broker().isPresent()) {
            required.add(id("fault.match." + api + ".broker"));
        }
        // A request already pending when the rule is armed is a predicate of its own: a backend that cannot give a parked request to the rule is
        // refused, never left to arm a rule that silently misses the request it was written for.
        if (rule.selector().includePending()) {
            required.add(id("fault.match." + api + ".pending"));
        }
        // Metadata and the administrative topic requests (CreateTopics 19, DeleteTopics 20, CreatePartitions 37) name topics and no
        // partitions; a rule that selects one needs its own predicate, so that a backend that predates it is refused and never matches
        // every request of the API.
        if (rule.selector().topic().isPresent() && NAMES_TOPICS.contains((int) rule.selector().api().value())) {
            required.add(id("fault.match." + api + ".topic"));
        }
        // A rule that fires more than once needs the lifetime it asks for: a backend that cannot repeat a rule is refused, never
        // left to fire it once and call that the rule.
        if (rule.selector().occurrence().isPersistent()) {
            required.add(id("fault.lifetime.persistent"));
        } else if (rule.selector().occurrence().repeats()) {
            required.add(id("fault.lifetime.counted"));
        }
        RuleAction action = rule.action();
        if (action instanceof RuleAction.ReturnError returnError) {
            required.add(id(prefix + "error." + api + "." + code(returnError.error())));
        } else if (action instanceof RuleAction.ReturnPartitionError partial) {
            required.add(id(prefix + "partial-error." + api + "." + code(partial.error())));
        } else if (action instanceof RuleAction.PatchResponse patch) {
            patch.patches().forEach(p -> {
                required.add(id(prefix + "patch." + api + "." + p.kind()));
                if (p instanceof ResponsePatch.CorruptFrame c && c.keepBytes().isPresent()) {
                    required.add(id(prefix + "patch." + api + ".truncate.keep-bytes"));
                }
            });
        } else if (action instanceof RuleAction.DisconnectConnection) {
            required.add(id(prefix + "disconnect." + api));
        } else if (action instanceof RuleAction.ResetConnection) {
            required.add(id(prefix + "reset." + api));
        } else if (action instanceof RuleAction.Observe) {
            // Observing needs no fault, and so no phase: the match is recorded as the request arrives.
            required.add(id("fault.observe." + api));
        } else if (action instanceof RuleAction.HoldRequest hold) {
            required.add(id(prefix + "hold." + api + (hold.releaseAfter().isPresent() ? ".bound" : ".signal")));
            // A hold that answers with an error on release needs that answer in its own right: the hold cell says the request can be held,
            // the answer cell that its release is the error, and the error's cell that the backend can word that error for the API.
            hold.answerOnRelease().ifPresent(error -> {
                required.add(id(prefix + "hold." + api + ".answer-error"));
                required.add(id(prefix + "error." + api + "." + code(error)));
            });
        } else if (action instanceof RuleAction.WithholdResponse withhold) {
            required.add(id(prefix + "withhold." + api + (withhold.releaseAfter().isPresent() ? ".bound" : ".signal")));
            withhold.replaceWithSnapshot().ifPresent(name -> required.add(id(prefix + "patch." + api + ".replay-response")));
            // Retention is an explicit policy of its own: a backend that cannot keep the response across the peer's close is refused,
            // never left to discard it at the close and call that the rule.
            withhold.retainOnPeerClose().ifPresent(bound -> required.add(id(prefix + "withhold." + api + ".survive-peer-close")));
        } else if (action instanceof RuleAction.ApplyMutation applyMutation) {
            required.add(id(prefix + "mutation." + api + "." + applyMutation.mutation().kind()));
        } else {
            // Java 17 has no exhaustive switch over a sealed type. Falling through would return only
            // fault.arming, so a rule would silently require far less than it needs and a backend could be
            // asked to honor an action it never claimed to support. Fail instead.
            throw new IllegalStateException("no capability mapping for rule action " + action.getClass().getName()
                    + ": add a branch to FaultCapabilities.required and its id to the class documentation");
        }
        return Set.copyOf(required);
    }

    private static String code(KafkaErrorCode code) {
        return code.value() < 0 ? "code-neg" + -code.value() : "code-" + code.value();
    }

    private static String kebab(String name) {
        return name.toLowerCase(Locale.ROOT).replace('_', '-');
    }

    private static CapabilityId id(String value) {
        return new CapabilityId(value);
    }
}
