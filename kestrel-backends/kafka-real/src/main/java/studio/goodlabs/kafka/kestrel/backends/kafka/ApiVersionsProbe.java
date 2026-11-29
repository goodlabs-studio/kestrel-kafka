// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.common.message.ApiVersionsRequestData;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.RequestHeaderData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.ApiVersionsResponse;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;

/**
 * Asks a broker which API versions it supports, over a connection of its own on the witness listener, and keeps only what
 * the interposer can honestly attribute. The effective profile of a session is built from this and never from a guess: an
 * API the broker supports and the interposer's parser does not know is left out, so a requirement on it is indeterminate
 * (ADR-0007) and a scenario that needs it is refused rather than run on a pipeline that cannot read it. A version the
 * parser knows beyond the broker's range is not claimed either: the range is the intersection of the two.
 */
final class ApiVersionsProbe {

    private static final int TIMEOUT_MILLIS = 15_000;

    private ApiVersionsProbe() {}

    /**
     * The versions the broker at {@code hostPort} supports and the interposer can attribute, per API; empty when the broker
     * could not be asked (nothing is then stated about it, and nothing is assumed).
     */
    static Map<KafkaApiKey, ApiVersionRange> read(String hostPort) {
        int colon = hostPort.lastIndexOf(':');
        InetSocketAddress address = new InetSocketAddress(hostPort.substring(0, colon), Integer.parseInt(hostPort.substring(colon + 1)));
        try (Socket socket = new Socket()) {
            socket.connect(address, TIMEOUT_MILLIS);
            socket.setSoTimeout(TIMEOUT_MILLIS);
            short version = ApiKeys.API_VERSIONS.latestVersion();
            ApiVersionsResponseData answer = ask(socket, version);
            if (answer.errorCode() == Errors.UNSUPPORTED_VERSION.code()) {
                // The protocol's own fallback: the broker names the highest version of ApiVersions it speaks, and the question is asked again.
                for (ApiVersionsResponseData.ApiVersion supported : answer.apiKeys()) {
                    if (supported.apiKey() == ApiKeys.API_VERSIONS.id) {
                        answer = ask(socket, (short) Math.min(supported.maxVersion(), version));
                        break;
                    }
                }
            }
            return answer.errorCode() == Errors.NONE.code() ? attributable(answer) : Map.of();
        } catch (IOException | RuntimeException e) {
            return Map.of();
        }
    }

    private static ApiVersionsResponseData ask(Socket socket, short version) throws IOException {
        RequestHeaderData header = new RequestHeaderData()
                .setRequestApiKey(ApiKeys.API_VERSIONS.id).setRequestApiVersion(version).setCorrelationId(1).setClientId("kestrel-kafka-backend");
        ApiVersionsRequestData body = new ApiVersionsRequestData()
                .setClientSoftwareName("kestrel-kafka-backend").setClientSoftwareVersion("0");
        KafkaInterposer.writeFrame(socket.getOutputStream(), frame(header, ApiKeys.API_VERSIONS.requestHeaderVersion(version), body, version));
        byte[] response = KafkaInterposer.readFrame(socket.getInputStream());
        if (response == null || response.length < 4) {
            throw new IOException("the broker closed the connection without answering ApiVersions");
        }
        // The response header of ApiVersions is always version 0: the correlation id and nothing else.
        ByteBuffer buffer = ByteBuffer.wrap(response, 4, response.length - 4).slice();
        return ApiVersionsResponse.parse(buffer, version).data();
    }

    private static byte[] frame(ApiMessage header, short headerVersion, ApiMessage body, short version) {
        ObjectSerializationCache cache = new ObjectSerializationCache();
        ByteBuffer buffer = ByteBuffer.allocate(header.size(cache, headerVersion) + body.size(cache, version));
        ByteBufferAccessor writable = new ByteBufferAccessor(buffer);
        header.write(writable, cache, headerVersion);
        body.write(writable, cache, version);
        return buffer.array();
    }

    private static Map<KafkaApiKey, ApiVersionRange> attributable(ApiVersionsResponseData answer) {
        Map<KafkaApiKey, ApiVersionRange> ranges = new HashMap<>();
        for (ApiVersionsResponseData.ApiVersion supported : answer.apiKeys()) {
            if (!ApiKeys.hasId(supported.apiKey())) {
                continue;
            }
            ApiKeys api = ApiKeys.forId(supported.apiKey());
            int min = Math.max(supported.minVersion(), api.oldestVersion());
            int max = Math.min(supported.maxVersion(), api.latestVersion());
            if (min <= max) {
                ranges.put(KafkaApiKey.of(api.id), new ApiVersionRange((short) min, (short) max));
            }
        }
        return Map.copyOf(ranges);
    }
}
