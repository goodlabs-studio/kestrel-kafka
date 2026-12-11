// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.fixture.kafka;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.RequestAndSize;
import org.apache.kafka.common.requests.RequestHeader;

/**
 * kafka-clients calls tests make whose signature differs between client lines, made the same way on every line, so one test source
 * compiles and runs on each. {@code AbstractRequest.parseRequest} takes a ByteBuffer up to 4.0 and a Readable from 4.1, and
 * {@code AppInfoParser} moved to an internal package in 4.4. Request builders changed too (the OffsetCommit and OffsetFetch
 * builders became factory methods in 4.1), so a probe that needs an exact request serializes its generated message directly.
 */
public final class KafkaClientsFixture {

    private static final Method PARSE_REQUEST = Arrays.stream(AbstractRequest.class.getMethods())
            .filter(m -> m.getName().equals("parseRequest") && m.getParameterCount() == 3)
            .findFirst()
            .orElseThrow(() -> new IllegalStateException("kafka-clients has no AbstractRequest.parseRequest(ApiKeys, short, body)"));

    /** The kafka-clients release on the classpath, as {@code AppInfoParser.getVersion()} reports it. */
    public static String version() {
        try (InputStream in = KafkaProducer.class.getResourceAsStream("/kafka/kafka-version.properties")) {
            if (in == null) {
                return "unknown";
            }
            Properties properties = new Properties();
            properties.load(in);
            return properties.getProperty("version", "unknown").trim();
        } catch (IOException e) {
            return "unknown";
        }
    }

    /** {@code AbstractRequest.parseRequest(api, version, body).request}: the body follows the request header. */
    public static AbstractRequest parseRequest(ApiKeys api, short version, ByteBuffer body) {
        Object argument = PARSE_REQUEST.getParameterTypes()[2] == ByteBuffer.class ? body : new ByteBufferAccessor(body);
        try {
            return ((RequestAndSize) PARSE_REQUEST.invoke(null, api, version, argument)).request;
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        } catch (InvocationTargetException e) {
            throw e.getCause() instanceof RuntimeException runtime ? runtime : new IllegalStateException(e.getCause());
        }
    }

    /**
     * A request frame without its length prefix: {@code header} and then {@code data} at the header's API version, as
     * {@code AbstractRequest.serializeWithHeader} writes it, without a request builder.
     */
    public static ByteBuffer serializeWithHeader(RequestHeader header, ApiMessage data) {
        ObjectSerializationCache cache = new ObjectSerializationCache();
        short headerVersion = header.headerVersion();
        short version = header.apiVersion();
        ByteBuffer buffer = ByteBuffer.allocate(header.data().size(cache, headerVersion) + data.size(cache, version));
        ByteBufferAccessor writable = new ByteBufferAccessor(buffer);
        header.data().write(writable, cache, headerVersion);
        data.write(writable, cache, version);
        buffer.flip();
        return buffer;
    }

    private KafkaClientsFixture() {}
}
