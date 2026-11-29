// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.time.Duration;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The mapping between the remote connection-rule messages and the domain's {@link ConnectionRule} (ADR-0017, "Decisions for
 * review (connection rules)"). Like {@link RemoteFaults}, nothing is defaulted: a count, a byte boundary or a
 * release bound that is not set is refused {@code INVALID_ARGUMENT} (0 is a real boundary for an output stall, so the fields
 * are {@code optional}), a stall without its bound is refused because a stall can never leak, and an action this host does not
 * know is refused rather than read as another one. The domain's own checks (a count of 1 to 1000, a bound of 1 ms to 60 s) are
 * the rules; this class only states what the wire did not say.
 */
final class RemoteConnectionRules {

    /** The wire feature of each action kind, in the order the schema lists them. */
    static final java.util.List<String> ACTION_FEATURES = java.util.List.of(
            "fault.connection.refuse.v1", "fault.connection.stop-reading.v1", "fault.connection.stall-input.v1",
            "fault.connection.stall-output.v1", "fault.connection.blackhole.v1",
            "fault.connection.fragment-output.v1", "fault.connection.throttle-output.v1", "fault.connection.selector.open.v1");

    private RemoteConnectionRules() {}

    static ConnectionRule toDomain(RemoteProto.ConnectionRuleSpec spec) {
        try {
            if (spec.getRuleId().isBlank()) {
                throw new IllegalArgumentException("the rule must name itself");
            }
            if (!spec.hasSelector()) {
                throw new IllegalArgumentException("the rule must state its selector");
            }
            if (!spec.hasAction()) {
                throw new IllegalArgumentException("the rule must state an action this host knows");
            }
            RemoteProto.ConnectionSelectorSpec wire = spec.getSelector();
            Optional<BrokerId> broker = wire.hasBrokerId() ? Optional.of(new BrokerId(wire.getBrokerId())) : Optional.empty();
            // The count is unsigned on the wire: a value above Integer.MAX_VALUE is read as huge, never as negative.
            long count = Integer.toUnsignedLong(wire.getCount());
            if (count < 1 || count > ConnectionSelector.MAX_COUNT) {
                throw new IllegalArgumentException("a connection rule acts on 1 to " + ConnectionSelector.MAX_COUNT + " connections: " + count);
            }
            return new ConnectionRule(new RuleId(spec.getRuleId()), new ConnectionSelector(broker, (int) count, wire.getIncludeOpen()), action(spec.getAction()));
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, String.valueOf(bad.getMessage()));
        }
    }

    private static Duration bound(boolean set, int millis) {
        if (!set) {
            throw new IllegalArgumentException("a stall states the bound that releases it: release_after_millis is required");
        }
        return Duration.ofMillis(Integer.toUnsignedLong(millis));
    }

    private static long bytes(boolean set, long value, String name) {
        if (!set) {
            throw new IllegalArgumentException(name + " is required (0 is a real boundary, so not set is not 0)");
        }
        if (value < 0) {
            throw new IllegalArgumentException(name + " does not fit a byte count");
        }
        return value;
    }

    private static ConnectionAction action(RemoteProto.ConnectionActionSpec wire) {
        switch (wire.getKindCase()) {
            case REFUSE:
                return new ConnectionAction.Refuse();
            case STOP_READING:
                return new ConnectionAction.StopReading(bound(wire.getStopReading().hasReleaseAfterMillis(), wire.getStopReading().getReleaseAfterMillis()));
            case STALL_INPUT:
                RemoteProto.StallInputAction in = wire.getStallInput();
                return new ConnectionAction.StallInput(bytes(in.hasAfterBytes(), in.getAfterBytes(), "after_bytes"),
                        bound(in.hasReleaseAfterMillis(), in.getReleaseAfterMillis()));
            case STALL_OUTPUT:
                RemoteProto.StallOutputAction out = wire.getStallOutput();
                return new ConnectionAction.StallOutput(bytes(out.hasAfterBytes(), out.getAfterBytes(), "after_bytes"),
                        bound(out.hasReleaseAfterMillis(), out.getReleaseAfterMillis()));
            case FRAGMENT_OUTPUT: {
                RemoteProto.FragmentOutputAction fragment = wire.getFragmentOutput();
                if (!fragment.hasChunkBytes() || !fragment.hasGapMillis()) {
                    throw new IllegalArgumentException("fragments state both chunk_bytes and gap_millis");
                }
                return new ConnectionAction.FragmentOutput(fragment.getChunkBytes(),
                        Duration.ofMillis(Integer.toUnsignedLong(fragment.getGapMillis())),
                        bound(fragment.hasReleaseAfterMillis(), fragment.getReleaseAfterMillis()));
            }
            case THROTTLE_OUTPUT: {
                RemoteProto.ThrottleOutputAction throttle = wire.getThrottleOutput();
                return new ConnectionAction.ThrottleOutput(bytes(throttle.hasBytesPerSecond(), throttle.getBytesPerSecond(), "bytes_per_second"),
                        bound(throttle.hasReleaseAfterMillis(), throttle.getReleaseAfterMillis()));
            }
            case BLACKHOLE:
                RemoteProto.BlackholeAction hole = wire.getBlackhole();
                return new ConnectionAction.Blackhole(bytes(hole.hasInputAfterBytes(), hole.getInputAfterBytes(), "input_after_bytes"),
                        bytes(hole.hasOutputAfterBytes(), hole.getOutputAfterBytes(), "output_after_bytes"),
                        bound(hole.hasReleaseAfterMillis(), hole.getReleaseAfterMillis()));
            default:
                throw new IllegalArgumentException("the rule must state an action this host knows");
        }
    }
}
