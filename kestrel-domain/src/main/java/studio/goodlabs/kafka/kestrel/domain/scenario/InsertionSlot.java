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
 * <p>A slot has a descriptive {@link #id} such as {@code before-retry}: a consumer inserts <em>at the slot</em> and never needs to know the recipe's
 * internal action identities, which only the anchor holds. A catalogue revision declares the slots its author means to offer and lists their ids in
 * its descriptor, so they are discoverable before anything is instantiated (owner holistic API review, 2026-12-14).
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
public record InsertionSlot(String id, Anchor anchor, Footprint covers, String fixture) {
    /** A slot's descriptive name: what a consumer inserts at, never a position of the plan the recipe was written for. */
    private static final Pattern ID = Pattern.compile("[a-z][a-z0-9]*(-[a-z0-9]+)*");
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
        Objects.requireNonNull(id, "id");
        if (id.length() > 64 || !ID.matcher(id).matches())
            throw new IllegalArgumentException("a slot has a descriptive lowercase id such as 'before-retry': letters, digits and single hyphens, at most 64 characters");
        Objects.requireNonNull(anchor, "anchor");
        Objects.requireNonNull(covers, "covers");
        Objects.requireNonNull(fixture, "fixture");
        if (!FIXTURE.matcher(fixture).matches()) throw new IllegalArgumentException("a slot names the neutrality fixture that supports it");
    }

    public static InsertionSlot before(String id, ActionRef action, Footprint covers, String fixture) {
        return new InsertionSlot(id, new ActionAnchor(action, ScenarioExtension.Position.BEFORE), covers, fixture);
    }

    public static InsertionSlot after(String id, ActionRef action, Footprint covers, String fixture) {
        return new InsertionSlot(id, new ActionAnchor(action, ScenarioExtension.Position.AFTER), covers, fixture);
    }

    public static InsertionSlot atCheckpoint(String id, CheckpointRef checkpoint, Footprint covers, String fixture) {
        return new InsertionSlot(id, new CheckpointAnchor(checkpoint), covers, fixture);
    }
}
