// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.MetadataUtils;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import studio.goodlabs.kafka.kestrel.host.wire.ClusterGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.CatalogueGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.EventsGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.FaultsGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.HostGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.OperationsGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.host.wire.ScenariosGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.SessionsGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.StateGrpc;

/**
 * A consumer of the remote API as a test writes one: plain generated stubs, a bearer secret, nothing of KESTREL's. It is
 * deliberately thin: the contracts are about what the host does, and a helper that hid a protocol would hide a defect.
 */
final class RemoteClient {

    final HostGrpc.HostBlockingStub host;
    final SessionsGrpc.SessionsBlockingStub sessions;
    final OperationsGrpc.OperationsBlockingStub operations;
    final EventsGrpc.EventsBlockingStub events;
    final EventsGrpc.EventsStub eventsAsync;
    final StateGrpc.StateBlockingStub state;
    final FaultsGrpc.FaultsBlockingStub faults;
    final ClusterGrpc.ClusterBlockingStub cluster;
    final ScenariosGrpc.ScenariosBlockingStub scenarios;
    final ScenariosGrpc.ScenariosStub scenariosAsync;
    final CatalogueGrpc.CatalogueBlockingStub catalogue;

    RemoteClient(ManagedChannel channel, String secret) {
        Metadata headers = new Metadata();
        if (secret != null) {
            headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + secret);
        }
        io.grpc.ClientInterceptor attach = MetadataUtils.newAttachHeadersInterceptor(headers);
        host = HostGrpc.newBlockingStub(channel).withInterceptors(attach);
        sessions = SessionsGrpc.newBlockingStub(channel).withInterceptors(attach);
        operations = OperationsGrpc.newBlockingStub(channel).withInterceptors(attach);
        events = EventsGrpc.newBlockingStub(channel).withInterceptors(attach);
        eventsAsync = EventsGrpc.newStub(channel).withInterceptors(attach);
        state = StateGrpc.newBlockingStub(channel).withInterceptors(attach);
        faults = FaultsGrpc.newBlockingStub(channel).withInterceptors(attach);
        cluster = ClusterGrpc.newBlockingStub(channel).withInterceptors(attach);
        scenarios = ScenariosGrpc.newBlockingStub(channel).withInterceptors(attach);
        scenariosAsync = ScenariosGrpc.newStub(channel).withInterceptors(attach);
        catalogue = CatalogueGrpc.newBlockingStub(channel).withInterceptors(attach);
    }

    static RemoteProto.CredentialVerifier verifierOf(String secret) {
        return RemoteProto.CredentialVerifier.newBuilder()
                .setAlgorithm("sha-256")
                .setDigest(ByteString.copyFrom(sha256(secret)))
                .build();
    }

    static String verifierText(String secret) {
        return "sha-256:" + java.util.HexFormat.of().formatHex(sha256(secret));
    }

    private static byte[] sha256(String secret) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(secret.getBytes(StandardCharsets.UTF_8));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** A create request for one broker and one topic on the scripted backend. */
    static RemoteProto.CreateSessionRequest.Builder create(String key, String sessionSecret) {
        return RemoteProto.CreateSessionRequest.newBuilder()
                .setIdempotencyKey(key)
                .setBackend("scripted")
                .setSpecification(RemoteProto.ClusterSpec.newBuilder()
                        .setBrokers(1)
                        .addTopics(RemoteProto.TopicSpec.newBuilder().setName("t").setPartitions(1))
                        .setKafkaRelease(RemoteProto.KafkaRelease.newBuilder().setMajor(3).setMinor(7)))
                .setSessionCredentialVerifier(verifierOf(sessionSecret));
    }

    /** The typed detail of a refusal, or null when the status carries none. */
    static RemoteProto.ErrorDetail detailOf(StatusRuntimeException e) {
        com.google.rpc.Status status = StatusProto.fromThrowable(e);
        if (status == null) {
            return null;
        }
        for (com.google.protobuf.Any any : status.getDetailsList()) {
            if (any.is(RemoteProto.ErrorDetail.class)) {
                try {
                    return any.unpack(RemoteProto.ErrorDetail.class);
                } catch (InvalidProtocolBufferException bad) {
                    throw new IllegalStateException(bad);
                }
            }
        }
        return null;
    }

    static RemoteProto.ErrorKind kindOf(StatusRuntimeException e) {
        RemoteProto.ErrorDetail detail = detailOf(e);
        return detail == null ? RemoteProto.ErrorKind.ERROR_KIND_UNSPECIFIED : detail.getKind();
    }

    /** A running subscription whose messages a test reads one at a time. */
    static final class Stream {
        final BlockingQueue<Object> messages = new LinkedBlockingQueue<>();
        final List<RemoteProto.SubscribeResponse> seen = new ArrayList<>();

        io.grpc.stub.StreamObserver<RemoteProto.SubscribeResponse> observer() {
            return new io.grpc.stub.StreamObserver<>() {
                @Override
                public void onNext(RemoteProto.SubscribeResponse value) {
                    messages.add(value);
                }

                @Override
                public void onError(Throwable t) {
                    messages.add(t);
                }

                @Override
                public void onCompleted() {
                    messages.add("done");
                }
            };
        }

        /** The next message, or null if none comes within the wait. A failure of the call is thrown. */
        RemoteProto.SubscribeResponse next(long millis) throws InterruptedException {
            Object message = messages.poll(millis, TimeUnit.MILLISECONDS);
            if (message == null) {
                return null;
            }
            if (message instanceof Throwable t) {
                throw new IllegalStateException(t);
            }
            if ("done".equals(message)) {
                return null;
            }
            RemoteProto.SubscribeResponse response = (RemoteProto.SubscribeResponse) message;
            seen.add(response);
            return response;
        }

        /** The failure of the call, if that is what comes next. */
        Throwable failure(long millis) throws InterruptedException {
            Object message = messages.poll(millis, TimeUnit.MILLISECONDS);
            return message instanceof Throwable t ? t : null;
        }
    }
}
