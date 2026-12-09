// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.apache.kafka.common.message.SyncGroupResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.JoinGroupRequest;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The bounded client recovery on the exact group wire, against a broker that answers exactly what the test scripts, one answer per
 * request. Every assertion is on the requests the broker actually received and the answers the client returned; nothing waits for time.
 */
class GroupWireRecoveryTest {
    /** One connection; each request is answered from the script for its API, and every request is recorded as it arrives. */
    private static final class ScriptedBroker {
        private final ServerSocket server;
        private final Map<ApiKeys, Deque<ApiMessage>> script = new EnumMap<>(ApiKeys.class);
        private final List<String> joinedAs = Collections.synchronizedList(new ArrayList<>());
        private final List<ApiKeys> received = Collections.synchronizedList(new ArrayList<>());
        private final Thread serving;
        private volatile Throwable failure;

        ScriptedBroker() throws Exception {
            server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
            serving = new Thread(this::serve, "scripted-broker");
            serving.setDaemon(true);
            serving.start();
        }
        String address() { return "127.0.0.1:" + server.getLocalPort(); }
        ScriptedBroker answer(ApiKeys api, ApiMessage... answers) {
            script.computeIfAbsent(api, k -> new ArrayDeque<>()).addAll(List.of(answers));
            return this;
        }
        private void serve() {
            try (Socket socket = server.accept(); var in = new DataInputStream(socket.getInputStream()); var out = new DataOutputStream(socket.getOutputStream())) {
                while (true) {
                    int length = in.readInt();
                    var frame = new byte[length];
                    in.readFully(frame);
                    var buffer = ByteBuffer.wrap(frame);
                    var header = RequestHeader.parse(buffer);
                    var api = header.apiKey();
                    received.add(api);
                    if (api == ApiKeys.JOIN_GROUP) {
                        var request = (JoinGroupRequest) org.apache.kafka.common.requests.AbstractRequest.parseRequest(api, header.apiVersion(), buffer).request;
                        joinedAs.add(request.data().memberId());
                    }
                    var next = script.get(api) == null ? null : script.get(api).poll();
                    if (next == null) throw new IllegalStateException("the script has no answer left for " + api);
                    var responseHeader = new ResponseHeader(header.correlationId(), api.responseHeaderVersion(header.apiVersion()));
                    var cache = new ObjectSerializationCache();
                    var data = responseHeader.data();
                    int size = data.size(cache, responseHeader.headerVersion()) + next.size(cache, header.apiVersion());
                    var out0 = ByteBuffer.allocate(size);
                    var writer = new ByteBufferAccessor(out0);
                    data.write(writer, cache, responseHeader.headerVersion());
                    next.write(writer, cache, header.apiVersion());
                    out.writeInt(size);
                    out.write(out0.array());
                    out.flush();
                }
            } catch (java.io.EOFException | java.net.SocketException closed) {
                // the client ended the connection
            } catch (Throwable invalid) {
                failure = invalid;
            }
        }
        void close() throws Exception {
            server.close();
            serving.join(5_000);
            assertThat(serving.isAlive()).as("the scripted broker stopped").isFalse();
            assertThat(failure).as("the scripted broker saw only scripted traffic").isNull();
        }
    }

    private static JoinGroupResponseData join(int error, String memberId, int generation) {
        return new JoinGroupResponseData().setErrorCode((short) error).setMemberId(memberId).setGenerationId(generation)
                .setProtocolName("range").setLeader(memberId);
    }
    private static SyncGroupResponseData sync(int error) { return new SyncGroupResponseData().setErrorCode((short) error); }

    private ScriptedBroker broker;
    private GroupWire member;

    @BeforeEach void connect() throws Exception { broker = new ScriptedBroker(); }
    @AfterEach void disconnect() throws Exception {
        try { if (member != null) member.close(); } finally { broker.close(); }
    }
    private GroupWire wire() throws Exception {
        member = new GroupWire("g", "t", WireConnection.open(broker.address(), 5_000));
        return member;
    }

    @Test void aMemberIdTheCoordinatorAssignsIsAdoptedAndAskedForAgain() throws Exception {
        broker.answer(ApiKeys.JOIN_GROUP, join(79, "m-1", -1), join(0, "m-1", 3));
        var wire = wire();
        assertThat(wire.joinStable(5_000)).isZero();
        assertThat(broker.joinedAs).containsExactly("", "m-1");
        assertThat(wire.memberId()).isEqualTo("m-1");
        assertThat(wire.generation()).isEqualTo(3);
    }

    @Test void anUnknownMemberStartsOverWithoutItsIdentity() throws Exception {
        broker.answer(ApiKeys.JOIN_GROUP, join(79, "m-1", -1), join(0, "m-1", 3), join(25, "", -1), join(79, "m-2", -1), join(0, "m-2", 4));
        var wire = wire();
        assertThat(wire.joinStable(5_000)).isZero();
        assertThat(wire.joinStable(5_000)).isZero();
        assertThat(broker.joinedAs).containsExactly("", "m-1", "m-1", "", "m-2");
        assertThat(wire.memberId()).isEqualTo("m-2");
    }

    @Test void aRebalanceInProgressIsAskedAgainAndAnyOtherAnswerIsReturnedAsItCame() throws Exception {
        broker.answer(ApiKeys.JOIN_GROUP, join(27, "", -1), join(16, "", -1));
        var wire = wire();
        assertThat(wire.joinStable(5_000)).isEqualTo(16);
        assertThat(broker.received).containsExactly(ApiKeys.JOIN_GROUP, ApiKeys.JOIN_GROUP);
    }

    @Test void aGroupThatNeverStabilisesFailsAfterExactlyTheBoundedNumberOfRequests() throws Exception {
        var answers = new ApiMessage[GroupWire.MAX_JOINS + 1];
        for (int i = 0; i < answers.length; i++) answers[i] = join(27, "", -1);
        broker.answer(ApiKeys.JOIN_GROUP, answers);
        var wire = wire();
        assertThatThrownBy(() -> wire.joinStable(5_000)).isInstanceOf(IllegalStateException.class).hasMessageContaining("did not stabilise");
        assertThat(broker.received).hasSize(GroupWire.MAX_JOINS);
    }

    @Test void aSyncRefusedAsStaleJoinsAgainAndSyncsOnce() throws Exception {
        broker.answer(ApiKeys.JOIN_GROUP, join(79, "m-1", -1), join(0, "m-1", 3), join(79, "m-1", -1), join(0, "m-1", 4))
              .answer(ApiKeys.SYNC_GROUP, sync(25), sync(0));
        var wire = wire();
        assertThat(wire.joinStable(5_000)).isZero();
        assertThat(wire.syncOrRejoin(5_000)).isZero();
        assertThat(broker.received).containsExactly(ApiKeys.JOIN_GROUP, ApiKeys.JOIN_GROUP, ApiKeys.SYNC_GROUP, ApiKeys.JOIN_GROUP, ApiKeys.JOIN_GROUP, ApiKeys.SYNC_GROUP);
        assertThat(wire.generation()).isEqualTo(4);
    }

    @Test void aSyncThatIsRefusedTwiceReportsTheSecondAnswerInsteadOfLooping() throws Exception {
        broker.answer(ApiKeys.JOIN_GROUP, join(79, "m-1", -1), join(0, "m-1", 3), join(0, "m-1", 4))
              .answer(ApiKeys.SYNC_GROUP, sync(22), sync(27));
        var wire = wire();
        assertThat(wire.joinStable(5_000)).isZero();
        assertThat(wire.syncOrRejoin(5_000)).isEqualTo(27);
        assertThat(broker.received.stream().filter(a -> a == ApiKeys.SYNC_GROUP).count()).isEqualTo(GroupWire.MAX_SYNCS);
    }

    @Test void aSyncThatSucceedsIsNotFollowedByAnyJoin() throws Exception {
        broker.answer(ApiKeys.JOIN_GROUP, join(79, "m-1", -1), join(0, "m-1", 3)).answer(ApiKeys.SYNC_GROUP, sync(0));
        var wire = wire();
        assertThat(wire.joinStable(5_000)).isZero();
        assertThat(wire.syncOrRejoin(5_000)).isZero();
        assertThat(broker.received.stream().filter(a -> a == ApiKeys.JOIN_GROUP).count()).isEqualTo(2);
    }
}
