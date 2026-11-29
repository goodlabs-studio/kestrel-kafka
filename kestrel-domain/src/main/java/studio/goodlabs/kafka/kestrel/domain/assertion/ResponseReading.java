// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * How the trace oracles read a response. What a response reported is only what the backend recorded: an
 * absent {@code errors} is not a response whose codes are all zero, and a truncated list of entity errors is a
 * prefix. So a response is {@link Reading#CLEAN} only when its codes were reported, complete and all zero,
 * {@link Reading#ERRORED} when a code that is not zero is shown (a prefix is enough to show one), and
 * {@link Reading#UNKNOWN} otherwise, which no oracle turns into a pass or into a failure.
 */
final class ResponseReading {

    enum Reading {
        CLEAN,
        ERRORED,
        UNKNOWN
    }

    private ResponseReading() {}

    /** The API of every request the trace observed, by request id. */
    static Map<RequestId, KafkaApiKey> apis(List<ScenarioEvent> trace) {
        Map<RequestId, KafkaApiKey> apis = new HashMap<>();
        for (ScenarioEvent event : trace) {
            if (event instanceof ScenarioEvent.RequestObserved request) {
                apis.put(request.requestId(), request.api());
            }
        }
        return apis;
    }

    /** Whether the response is clean, errored or cannot be told. */
    static Reading reading(ScenarioEvent.ResponseWritten response) {
        if (response.errors().isEmpty()) {
            // The backend recorded no codes: the top-level code, if it recorded that, can only show an error.
            return response.error().filter(code -> !code.equals(KnownKafkaIds.NONE)).isPresent()
                    ? Reading.ERRORED
                    : Reading.UNKNOWN;
        }
        ResponseErrors errors = response.errors().get();
        boolean top = errors.topLevel().filter(code -> !code.equals(KnownKafkaIds.NONE)).isPresent();
        boolean entity = errors.entities().stream().anyMatch(e -> !e.error().equals(KnownKafkaIds.NONE));
        if (top || entity) {
            return Reading.ERRORED;
        }
        return errors.entitiesTruncated() ? Reading.UNKNOWN : Reading.CLEAN;
    }

    /** Whether the response is shown to carry {@code code}: yes, no (the report is complete and lacks it), or unknown. */
    static Boolean carries(ScenarioEvent.ResponseWritten response, KafkaErrorCode code) {
        if (response.errors().isEmpty()) {
            return response.error().filter(code::equals).isPresent() ? Boolean.TRUE : null;
        }
        ResponseErrors errors = response.errors().get();
        boolean shown = errors.topLevel().filter(code::equals).isPresent()
                || errors.entities().stream().anyMatch(e -> e.error().equals(code));
        if (shown) {
            return Boolean.TRUE;
        }
        return errors.entitiesTruncated() ? null : Boolean.FALSE;
    }
}
