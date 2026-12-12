// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActionEffects;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReadAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWireAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.ClientOperationAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Derivation;
import studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot;
import studio.goodlabs.kafka.kestrel.domain.scenario.Lineage;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.StepEffects;
import studio.goodlabs.kafka.kestrel.domain.scenario.Steps;
import studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract;

/**
 * Composition of a definition (consolidation design 5.5, algebra R10, #525 S6): the one transformation Java and the remote host share, so
 * both produce the same definition and the same digest.
 *
 * <p>Two kinds make different promises, and are kept apart:
 * <ul>
 * <li>{@link #extend}: an <strong>additive extension</strong> adds steps at named top-level pauses, actions at named anchors and
 *     assertions, and keeps the base's obligations (every base action, step order, assertion and requirement) and its execution
 *     contract. An inserted action or step is accepted only if it is classified {@link studio.goodlabs.kafka.kestrel.domain.scenario.Effect#NONE}
 *     or {@link studio.goodlabs.kafka.kestrel.domain.scenario.Effect#READ_ONLY} (necessary, never sufficient) <em>and</em> its interference
 *     footprint is empty or covered by an {@link InsertionSlot} the base declares at that anchor. A slot is a contract the base's author
 *     declares and fixtures exercise, not a proof of noninterference; where neutrality cannot be established the answer is a derivation.</li>
 * <li>{@link #derive}: a <strong>derived definition</strong> may change anything and promises nothing inherited: it is renamed, restates
 *     the base's assertions only by choice, inherits no slot and records the base digest as lineage.</li>
 * </ul>
 * Either refuses atomically with {@link IllegalArgumentException} and leaves the base untouched.
 */
public final class ScenarioComposition {
    private ScenarioComposition() {}

    /** The refusal every non-neutral insertion gets, with the reason after it. */
    private static String notNeutral(String what, String reason) {
        return what + " cannot be established as experiment-neutral for this definition; use a derived definition (" + reason + ")";
    }

    // ---- additive extension -----------------------------------------------------------------------------------------------------

    public static PortableScenario extend(PortableScenario base, ScenarioExtension extension, String baseDigest) {
        Objects.requireNonNull(base, "base");
        Objects.requireNonNull(extension, "extension");
        var lineage = Lineage.extending(baseDigest);
        if (extension.name().isBlank()) throw new IllegalArgumentException("an extended experiment needs a nonblank name");
        var plan = base.actorPlan();
        for (var checkpoint : extension.checkpoints()) {
            if (checkpoint.declareIntervention()) {
                throw new IllegalArgumentException(notNeutral("the product intervention declared at checkpoint '" + checkpoint.name() + "'",
                        "an intervention is a product action KESTREL cannot show leaves the experiment unchanged"));
            }
            for (var step : checkpoint.beforeResume()) requireNeutral(step, checkpoint.name(), base.slots());
        }
        var actions = extension.actions().isEmpty() ? plan : Optional.of(insertActions(base, extension.actions(), true));
        return compose(base, extension.name(), extension.checkpoints(), actions, List.of(), extension.assertions(), base.slots(), lineage, true);
    }

    private static void requireNeutral(Step step, String checkpoint, List<InsertionSlot> slots) {
        var what = "step " + step.getClass().getSimpleName() + " at checkpoint '" + checkpoint + "'";
        var classified = StepEffects.classify(step);
        if (!classified.effect().mayBeInserted()) {
            throw new IllegalArgumentException(notNeutral(what, "its effect is " + classified.effect() + ", and only NONE and READ_ONLY steps are considered"));
        }
        if (classified.footprint().isEmpty()) return;
        for (var slot : slots) {
            if (slot.anchor() instanceof InsertionSlot.CheckpointAnchor at && at.checkpoint().name().equals(checkpoint)
                    && classified.footprint().coveredBy(slot.covers())) return;
        }
        throw new IllegalArgumentException(notNeutral(what, "its interference footprint is not covered by a slot the definition declares at that checkpoint"));
    }

    // ---- derivation -------------------------------------------------------------------------------------------------------------

    public static PortableScenario derive(Derivation derivation, String baseDigest) {
        Objects.requireNonNull(derivation, "derivation");
        var base = derivation.base();
        if (derivation.name().equals(base.scenario().name()))
            throw new IllegalArgumentException("a derived experiment needs a name of its own: it is never the base under its own name");
        var plan = base.actorPlan();
        if (!derivation.actions().isEmpty() && plan.isEmpty()) throw new IllegalArgumentException("inserting actions needs a typed actor plan");
        var edited = derivation.actions().isEmpty() ? plan : Optional.of(insertActions(base, derivation.actions(), false));
        var restated = new ArrayList<Assertion>();
        var names = new HashSet<String>();
        base.scenario().assertions().forEach(a -> names.add(a.name()));
        for (var name : derivation.restated()) {
            if (!names.contains(name)) throw new IllegalArgumentException("assertion '" + name + "' cannot be restated: the base has no such assertion");
        }
        for (var assertion : base.scenario().assertions()) {
            if (derivation.restateAll() || derivation.restated().contains(assertion.name())) restated.add(assertion);
        }
        if (restated.isEmpty() && derivation.assertions().isEmpty())
            throw new IllegalArgumentException("a derived definition states its own obligations: restate base assertions or add some");
        // The base's slots are a contract about the base: they are not inherited. The derivation declares its own.
        return compose(base, derivation.name(), derivation.checkpoints(), edited, restated, derivation.assertions(), derivation.slots(),
                Lineage.derivedFrom(baseDigest), false);
    }

    // ---- shared ------------------------------------------------------------------------------------------------------------------

    /**
     * @param carried the base assertions the output keeps ({@code appended} are added to them); for an extension that is every base
     *        assertion, for a derivation it is the restated ones
     */
    private static PortableScenario compose(PortableScenario base, String name, List<ScenarioExtension.Checkpoint> checkpoints,
            Optional<ActorWorkload> plan, List<Assertion> carried, List<Assertion> appended, List<InsertionSlot> slots, Lineage lineage,
            boolean additive) {
        var scenario = base.scenario();
        var seen = new HashSet<String>();
        for (var checkpoint : checkpoints) {
            if (checkpoint.name().isBlank()) throw new IllegalArgumentException("an extension checkpoint needs a name");
            if (!seen.add(checkpoint.name())) throw new IllegalArgumentException("checkpoint " + checkpoint.name() + " is stated twice in the extension");
            for (var step : checkpoint.beforeResume()) forbidden(step, checkpoint.name());
        }
        List<Assertion> assertions = new ArrayList<>(additive ? scenario.assertions() : carried);
        var assertionNames = new HashSet<String>();
        assertions.forEach(a -> assertionNames.add(a.name()));
        for (var assertion : appended) {
            if (!assertionNames.add(assertion.name())) throw new IllegalArgumentException("assertion " + assertion.name()
                    + " would repeat a name, so a verdict could not say which obligation it is");
        }
        assertions.addAll(appended);
        var actors = plan;
        for (var checkpoint : checkpoints) {
            if (!checkpoint.declareIntervention()) continue;
            var typed = actors.orElseThrow(() -> new IllegalArgumentException("declaring an intervention at " + checkpoint.name()
                    + " needs a typed actor plan"));
            if (!typed.checkpoints().contains(checkpoint.name())) throw new IllegalArgumentException("intervention checkpoint "
                    + checkpoint.name() + " is not an actor checkpoint of the plan");
            if (typed.interventionCheckpoints().contains(checkpoint.name())) continue;
            var interventions = new ArrayList<>(typed.interventionCheckpoints());
            interventions.add(checkpoint.name());
            actors = Optional.of(new ActorWorkload(typed.topic(), typed.actors(), typed.actions(), interventions, typed.initiallyAbsentPartitions()));
        }
        // What the plan reads and what it asks of the wire is judged by an assertion derived from the plan itself (#455), never
        // restated by an author. An inserted read or wire exchange therefore re-derives it: the original expectations stay, in plan
        // order, and the new ones are added, so the obligation only ever grows.
        if (actors.isPresent() && base.actorPlan().isPresent()) {
            rederive(assertions, base.actorPlan().get(), actors.get());
        }
        Scenario composed;
        if (scenario.hasVariants()) {
            var variants = new ArrayList<ScenarioVariant>();
            for (var variant : scenario.variants()) {
                variants.add(new ScenarioVariant(variant.name(), variant.applicability(),
                        insertSteps(variant.steps(), checkpoints, "variant '" + variant.name() + "'"), variant.premises()));
            }
            composed = new Scenario(name, scenario.cluster(), scenario.requirements(), scenario.steps(), assertions, scenario.deadline(),
                    scenario.compatibility(), variants);
        } else {
            composed = new Scenario(name, scenario.cluster(), scenario.requirements(), insertSteps(scenario.steps(), checkpoints, "the definition"),
                    assertions, scenario.deadline(), scenario.compatibility(), List.of());
        }
        final PortableScenario output;
        try {
            var contract = actors.<WorkloadContract>map(WorkloadContract.ActorPlan::new).orElse(base.workload());
            output = new PortableScenario(composed, contract, slots, Optional.of(lineage));
        } catch (IllegalArgumentException | NullPointerException malformed) {
            throw new IllegalArgumentException("the composed definition is not valid: " + malformed.getMessage());
        }
        var invalid = ScenarioValidation.validate(output);
        if (invalid.isPresent()) {
            throw new IllegalArgumentException("the composed definition is not valid: "
                    + (invalid.get() instanceof ScenarioOutcome.Invalid detail ? detail.detail() : invalid.get().toString()));
        }
        return output;
    }

    private static void rederive(List<Assertion> assertions, ActorWorkload before, ActorWorkload after) {
        var read = ActorReadAdmission.oracle(after);
        var wire = ActorWireAdmission.oracle(after);
        var priorRead = ActorReadAdmission.oracle(before);
        var priorWire = ActorWireAdmission.oracle(before);
        for (int i = 0; i < assertions.size(); i++) {
            var a = assertions.get(i);
            if (a instanceof ActorReadOracle && read.isPresent() && priorRead.map(a::equals).orElse(false)) assertions.set(i, read.get());
            else if (a instanceof ActorWireOracle && wire.isPresent() && priorWire.map(a::equals).orElse(false)) assertions.set(i, wire.get());
        }
        if (read.isPresent() && assertions.stream().noneMatch(ActorReadOracle.class::isInstance)) assertions.add(read.get());
        // An inserted send must be judged too: the outcomes the definition already states stay as they are, in their order, and each new send is
        // required to be acknowledged (the common case), so the obligation only ever grows.
        var sends = ClientOperationAdmission.oracle(after);
        if (sends.isPresent()) {
            var kept = new ArrayList<ClientOperationOracle.Expected>();
            int at = -1;
            for (int i = 0; i < assertions.size(); i++) if (assertions.get(i) instanceof ClientOperationOracle stated) { at = i; kept.addAll(stated.operations()); }
            var judged = new HashSet<ActionRef>();
            kept.forEach(e -> judged.add(e.action()));
            for (var expected : sends.get().operations()) if (judged.add(expected.action())) kept.add(expected);
            var merged = new ClientOperationOracle(kept);
            if (at >= 0) assertions.set(at, merged); else assertions.add(merged);
        }
        if (wire.isPresent() && assertions.stream().noneMatch(ActorWireOracle.class::isInstance)) assertions.add(wire.get());
    }

    /**
     * Insert planned actions before or after their anchors. Structural rules, for both kinds: the anchor exists, new ids are named and
     * unique, no base action refers to an inserted one (a base action never changes, and the plan only resolves earlier references),
     * and no checkpoint is added (it would create a synchronization obligation). For an extension each action must also be neutral.
     */
    private static ActorWorkload insertActions(PortableScenario base, List<ScenarioExtension.ActionInsertion> insertions, boolean additive) {
        var plan = base.actorPlan().orElseThrow(() -> new IllegalArgumentException("inserting actions needs a typed actor plan"));
        var result = new ArrayList<>(plan.actions());
        var ids = new HashSet<ActionId>(plan.ids());
        var places = new HashSet<String>();
        for (var insertion : insertions) {
            if (!places.add(insertion.anchor() + "/" + insertion.position()))
                throw new IllegalArgumentException("action insertions " + insertion.position() + " '" + insertion.anchor() + "' are stated twice, so their order is ambiguous");
            int at = -1;
            for (int i = 0; i < result.size(); i++) if (result.get(i).id().equals(insertion.anchor().id())) at = i;
            if (at < 0) throw new IllegalArgumentException("action insertion anchor '" + insertion.anchor() + "' is not an action of the plan");
            for (PlannedAction planned : insertion.actions()) {
                if (planned.id().isLegacy())
                    throw new IllegalArgumentException("inserted action id '" + planned.id() + "' is the reserved legacy form; an inserted action has a name");
                if (!ids.add(planned.id())) throw new IllegalArgumentException("inserted action id '" + planned.id() + "' is already an action of the plan");
                if (planned.action() instanceof ActorWorkload.Checkpoint)
                    throw new IllegalArgumentException("action '" + planned.id() + "' is a checkpoint: an insertion cannot add a synchronization point");
                if (additive) requireNeutral(planned, plan, insertion, base.slots());
            }
            result.addAll(insertion.position() == ScenarioExtension.Position.BEFORE ? at : at + 1, insertion.actions());
        }
        try {
            return new ActorWorkload(plan.topic(), plan.actors(), result, plan.interventionCheckpoints(), plan.initiallyAbsentPartitions());
        } catch (IllegalArgumentException malformed) {
            throw new IllegalArgumentException("the composed plan is not valid: " + malformed.getMessage());
        }
    }

    private static void requireNeutral(PlannedAction planned, ActorWorkload plan, ScenarioExtension.ActionInsertion insertion, List<InsertionSlot> slots) {
        var what = "action '" + planned.id() + "'";
        var classified = ActionEffects.classify(planned.action(), plan.topic());
        if (!classified.effect().mayBeInserted()) {
            throw new IllegalArgumentException(notNeutral(what, "its effect is " + classified.effect() + ", and only NONE and READ_ONLY actions are considered"));
        }
        if (classified.footprint().isEmpty()) return;
        for (var slot : slots) {
            if (slot.anchor() instanceof InsertionSlot.ActionAnchor at && at.action().equals(insertion.anchor())
                    && at.position() == insertion.position() && classified.footprint().coveredBy(slot.covers())) return;
        }
        throw new IllegalArgumentException(notNeutral(what, "its interference footprint is not covered by a slot the definition declares "
                + insertion.position().name().toLowerCase(java.util.Locale.ROOT) + " '" + insertion.anchor() + "'"));
    }

    private static void forbidden(Step step, String checkpoint) {
        for (var nested : Steps.flatten(List.of(step))) {
            if (nested instanceof Step.AwaitWorkloadCheckpoint || nested instanceof Step.ResumeWorkload
                    || nested instanceof Step.StartWorkload || nested instanceof Step.AwaitWorkload || nested instanceof Step.AwaitSignal)
                throw new IllegalArgumentException("an extension step at " + checkpoint + " may not create or consume workload checkpoints, "
                        + "start or await the workload, or wait for a signal: " + nested.getClass().getSimpleName());
        }
    }

    private static List<Step> insertSteps(List<Step> base, List<ScenarioExtension.Checkpoint> checkpoints, String where) {
        var result = new ArrayList<>(base);
        for (var checkpoint : checkpoints) {
            int resume = anchor(result, checkpoint.name(), where);
            result.addAll(resume, checkpoint.beforeResume());
        }
        return result;
    }

    /** The index of the one top-level resume of the checkpoint, after its one top-level await; otherwise a refusal. */
    private static int anchor(List<Step> steps, String name, String where) {
        int await = -1, resume = -1, awaits = 0, resumes = 0;
        for (int i = 0; i < steps.size(); i++) {
            var step = steps.get(i);
            if (step instanceof Step.AwaitWorkloadCheckpoint a && a.name().equals(name)) { awaits++; await = i; }
            if (step instanceof Step.ResumeWorkload r && r.name().equals(name)) { resumes++; resume = i; }
        }
        int nestedAwaits = 0, nestedResumes = 0;
        for (var step : Steps.flatten(steps)) {
            if (step instanceof Step.AwaitWorkloadCheckpoint a && a.name().equals(name)) nestedAwaits++;
            if (step instanceof Step.ResumeWorkload r && r.name().equals(name)) nestedResumes++;
        }
        if (nestedAwaits == 0 && nestedResumes == 0) throw new IllegalArgumentException("checkpoint " + name + " is absent from " + where);
        if (nestedAwaits != awaits || nestedResumes != resumes) throw new IllegalArgumentException("checkpoint " + name + " in " + where
                + " is nested in a composite step; only a top-level pause can be extended");
        if (awaits != 1 || resumes != 1) throw new IllegalArgumentException("checkpoint " + name + " is ambiguous or unmatched in " + where
                + " (" + awaits + " await, " + resumes + " resume)");
        if (await > resume) throw new IllegalArgumentException("checkpoint " + name + " in " + where + " resumes before it is awaited");
        return resume;
    }
}
