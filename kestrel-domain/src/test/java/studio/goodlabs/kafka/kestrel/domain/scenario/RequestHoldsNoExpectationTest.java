// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.RecordComponent;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

/**
 * The request, the actual and the expectation are three statements (API vision, section 6; algebra rule R2; #525 S21): an action is the request, a
 * receipt is what was observed, and what the experiment requires is the definition's assertion. This guards the first: no record of the plan
 * vocabulary may carry a component that states what its answer must be, except the ones listed below, which are the requests that have not been
 * separated yet. The list can only shrink (a name that no longer carries such a component fails this test until it is removed from the list), and a
 * new action that embeds an expectation is refused.
 */
@Tag("slice:S21")
class RequestHoldsNoExpectationTest {
    static final Pattern STATES_AN_ANSWER = Pattern.compile("expected.*|errors?|outcome|requiredToken|requireRecords|requireNewIdentity|requiredReplicas|requiredOfflineReplicas|absentBrokers");

    /** Records of {@link ActorWorkload} that still state what their answer must be in the request: slated for the remaining S21 families. */
    private static final Set<String> NOT_YET_SEPARATED = Set.of();

    private static Set<String> carriers() {
        var found = new TreeSet<String>();
        for (var type : ActorWorkload.class.getDeclaredClasses()) {
            if (!type.isRecord()) continue;
            for (RecordComponent component : type.getRecordComponents()) {
                if (STATES_AN_ANSWER.matcher(component.getName()).matches()) found.add(type.getSimpleName());
            }
        }
        return found;
    }

    @Test void noRequestStatesWhatItsAnswerMustBeExceptTheOnesNotYetSeparated() {
        var unexpected = new TreeSet<>(carriers());
        unexpected.removeAll(NOT_YET_SEPARATED);
        assertEquals(Set.of(), unexpected, "a request that states the answer it expects: state it in the definition's assertion instead");
    }

    @Test void theListOfRequestsNotYetSeparatedOnlyShrinks() {
        var stale = new TreeSet<>(NOT_YET_SEPARATED);
        stale.removeAll(carriers());
        assertEquals(Set.of(), stale, "separated: remove from the list");
    }

    @Test void theSeparatedRequestsHoldNoExpectationOfTheirAnswer() {
        for (var name : Set.of("WireProduce", "WireListOffset", "WirePartitionRead", "GroupExchange", "TransactionExchange", "EstablishRouting",
                "NativeListOffset", "MemberRequest", "OffsetRequest", "TopicCreation", "TopicAdminResource", "EpochEndOffset", "WireMetadata", "CheckConsumerErrors",
                "WireThrottleProbe", "ProduceAttempt", "CommitAttempt", "ProduceEntity", "PollRecords", "PollNative", "PollTopicRecords", "AwaitValues", "CheckRevocations",
                "AwaitAssignment", "ExternalFinish", "ProcessOne")) {
            assertTrue(!carriers().contains(name), name + " holds no expectation of its answer");
        }
    }
}
