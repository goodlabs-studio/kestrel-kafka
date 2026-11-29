// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Every {@link RuntimePremise} variant must be evaluated. Java 17 cannot check a switch over a sealed
 * type for exhaustiveness, so this test does: adding a variant without a sample here fails, and a
 * variant the evaluator does not know fails loudly instead of reading as a premise that held.
 */
class PremiseEvaluatorTest {

    private static final Map<Class<?>, RuntimePremise> SAMPLES = Map.of(
            RuntimePremise.ApiVersionObserved.class,
            new RuntimePremise.ApiVersionObserved(KnownKafkaIds.PRODUCE, ApiVersionRange.of(9, 9)));

    @Test
    void everyRuntimePremiseVariantHasASampleHere() {
        Set<Class<?>> variants = new HashSet<>(Set.of(RuntimePremise.class.getPermittedSubclasses()));

        assertThat(SAMPLES.keySet())
                .as("a new RuntimePremise variant needs a sample in this test and an evaluation in PremiseEvaluator")
                .isEqualTo(variants);
    }

    @Test
    void everyRuntimePremiseVariantIsEvaluatedAndAnEmptyTraceDoesNotSatisfyIt() {
        for (RuntimePremise premise : SAMPLES.values()) {
            assertThat(PremiseEvaluator.violations(List.of(premise), List.of()))
                    .as("%s must be violated by a trace that shows nothing", premise)
                    .hasSize(1);
        }
    }
}
