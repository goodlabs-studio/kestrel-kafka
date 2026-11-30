// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.nio.ByteBuffer;
import org.apache.kafka.common.message.ResponseHeaderData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.ProduceRequest;

/**
 * Responses the interposer makes itself, encoded with the Kafka client's own message classes so the layout of every
 * version is Kafka's. Such a response is <em>synthetic</em>: no broker produced it (ADR-0015 section 5), and a scenario
 * that needs a genuine broker error must not be given one of these.
 */
final class ResponseFrames {

    private ResponseFrames() {}

    /** A Produce response that reports {@code errorCode} for every partition of the request, without the length prefix. */
    static byte[] produceError(ProduceRequest request, int correlationId, int errorCode) {
        Errors error = Errors.forCode((short) errorCode);
        return frame(ApiKeys.PRODUCE, request.version(), correlationId,
                request.getErrorResponse(0, error.exception()).data());
    }

    private static byte[] frame(ApiKeys api, short version, int correlationId, ApiMessage data) {
        short headerVersion = api.responseHeaderVersion(version);
        ResponseHeaderData header = new ResponseHeaderData().setCorrelationId(correlationId);
        ObjectSerializationCache cache = new ObjectSerializationCache();
        int size = header.size(cache, headerVersion) + data.size(cache, version);
        ByteBuffer buffer = ByteBuffer.allocate(size);
        ByteBufferAccessor writable = new ByteBufferAccessor(buffer);
        header.write(writable, cache, headerVersion);
        data.write(writable, cache, version);
        return buffer.array();
    }
}
