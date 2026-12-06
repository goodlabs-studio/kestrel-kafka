// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.*;
import java.util.regex.Pattern;

/** Non-secret client adapter identity and explicit intervention choices, bound before execution. */
public record ActorBinding(String clientProfile, List<Intervention> interventions) {
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}");
    public enum Mode { DIRECT_CONTROL, EXTERNAL }
    public record Intervention(String checkpoint, Mode mode, String actionId) {
        public Intervention {
            Objects.requireNonNull(mode); Objects.requireNonNull(actionId);
            if (!ID.matcher(checkpoint).matches() || (mode == Mode.DIRECT_CONTROL ? !actionId.isEmpty() : !ID.matcher(actionId).matches()))
                throw new IllegalArgumentException("invalid intervention identity or mode");
        }
    }
    public ActorBinding {
        if (!ID.matcher(clientProfile).matches()) throw new IllegalArgumentException("invalid client adapter identity");
        interventions = List.copyOf(interventions);
        if (interventions.stream().map(Intervention::checkpoint).distinct().count() != interventions.size())
            throw new IllegalArgumentException("duplicate intervention checkpoint");
    }
    public void validate(List<String> checkpoints) {
        if (!checkpoints.equals(interventions.stream().map(Intervention::checkpoint).toList()))
            throw new IllegalArgumentException("intervention order or identity differs");
    }
    /** A receipt repeats the bound choice. It is not proof of a product's external effect. */
    public void validateReceipt(String checkpoint, Intervention receipt) {
        var expected = interventions.stream().filter(i -> i.checkpoint().equals(checkpoint)).findFirst().orElse(null);
        if (!Objects.equals(expected, receipt)) throw new IllegalArgumentException("intervention receipt must match the bound checkpoint");
    }
}
