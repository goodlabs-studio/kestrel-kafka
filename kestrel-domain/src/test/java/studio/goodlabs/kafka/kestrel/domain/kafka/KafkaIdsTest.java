// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class KafkaIdsTest {

    @Test
    void unknownApiKeyIsRepresentableAndUnnamed() {
        KafkaApiKey future = KafkaApiKey.of(32000);

        assertThat(future.value()).isEqualTo((short) 32000);
        assertThat(future.knownName()).isEmpty();
        assertThat(future).hasToString("ApiKey(32000)");
    }

    @Test
    void unknownErrorCodeIsRepresentableAndUnnamed() {
        KafkaErrorCode future = KafkaErrorCode.of(31000);

        assertThat(future.knownName()).isEmpty();
        assertThat(future).hasToString("ErrorCode(31000)");
    }

    @Test
    void knownIdsResolveToTheirNames() {
        assertThat(KafkaApiKey.of(0)).isEqualTo(KnownKafkaIds.PRODUCE).hasToString("Produce");
        assertThat(KnownKafkaIds.NOT_LEADER_OR_FOLLOWER).hasToString("NOT_LEADER_OR_FOLLOWER");
    }

    @Test
    void errorCodesMayBeNegativeButApiKeysMayNot() {
        assertThat(KafkaErrorCode.of(-1)).isEqualTo(KnownKafkaIds.UNKNOWN_SERVER_ERROR);
        assertThatThrownBy(() -> KafkaApiKey.of(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void outOfRangeValuesAreRejected() {
        assertThatThrownBy(() -> KafkaApiKey.of(Short.MAX_VALUE + 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> KafkaErrorCode.of(Short.MIN_VALUE - 1)).isInstanceOf(IllegalArgumentException.class);
    }
}
