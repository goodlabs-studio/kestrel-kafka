// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.Objects;
import java.util.regex.Pattern;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef;

/**
 * A place the author of a definition declares an additive extension may add something (consolidation design 5.5, algebra R10, #525 S6).
 *
 * <p>A slot is a fixed, reviewed statement: "at this anchor, whatever has a footprint covered by {@link #covers} cannot match any fault
 * selector, count, window or attribution rule of this definition". It is data in the definition (it changes the digest, so it exists
 * only in a new or authored revision) and names the executable neutrality {@link #fixture} that supports it, with a positive case and a
 * deliberate negative one.
 *
 * <p><strong>It is a contract the author declares and fixtures exercise against the reference implementations. It is not a proof of
 * noninterference for an arbitrary consumer implementation</strong>: a consumer's own client, product code and timing are outside what
 * KESTREL can analyse. Nothing may describe it as a proof.
 */
public record InsertionSlot(Anchor anchor, Footprint covers, String fixture) {
    private static final Pattern FIXTURE = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:/#-]{0,127}");

    public sealed interface Anchor permits ActionAnchor, CheckpointAnchor {}

    /** Actions inserted immediately {@link ScenarioExtension.Position before or after} the named action. */
    public record ActionAnchor(ActionRef action, ScenarioExtension.Position position) implements Anchor {
        public ActionAnchor {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(position, "position");
        }
    }

    /** Steps inserted immediately before the resume of the named top-level pause, after the base steps of that pause. */
    public record CheckpointAnchor(CheckpointRef checkpoint) implements Anchor {
        public CheckpointAnchor { Objects.requireNonNull(checkpoint, "checkpoint"); }
    }

    public InsertionSlot {
        Objects.requireNonNull(anchor, "anchor");
        Objects.requireNonNull(covers, "covers");
        Objects.requireNonNull(fixture, "fixture");
        if (!FIXTURE.matcher(fixture).matches()) throw new IllegalArgumentException("a slot names the neutrality fixture that supports it");
    }

    public static InsertionSlot before(ActionRef action, Footprint covers, String fixture) {
        return new InsertionSlot(new ActionAnchor(action, ScenarioExtension.Position.BEFORE), covers, fixture);
    }

    public static InsertionSlot after(ActionRef action, Footprint covers, String fixture) {
        return new InsertionSlot(new ActionAnchor(action, ScenarioExtension.Position.AFTER), covers, fixture);
    }

    public static InsertionSlot atCheckpoint(CheckpointRef checkpoint, Footprint covers, String fixture) {
        return new InsertionSlot(new CheckpointAnchor(checkpoint), covers, fixture);
    }
}
