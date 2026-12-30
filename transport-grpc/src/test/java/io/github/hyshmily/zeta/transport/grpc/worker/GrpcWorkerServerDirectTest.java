/*
 * Copyright 2026 Hyshmily. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.hyshmily.zeta.transport.grpc.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.testkit.GrpcCluster;
import io.github.hyshmily.zeta.transport.grpc.testkit.HandshakeFaultInterceptor;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.CallOptions;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.ssl.DefaultSslBundleRegistry;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.pem.PemSslStoreBundle;
import org.springframework.boot.ssl.pem.PemSslStoreDetails;

/** Direct in-process tests for {@link GrpcWorkerServer} lifecycle, hooks, subscriptions, and gating. */
@ZetaIntegrationTest
class GrpcWorkerServerDirectTest {

  private static final TransportTuning TUNING = new TransportTuning(
    1 << 20,
    64,
    1 << 20,
    256 * 1024,
    30_000L,
    10_000L,
    true,
    22_500L,
    0L
  );

  @Test
  void lifecycleValidationAndStartCloseIdempotency() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    ExecutorService callExecutor = Executors.newFixedThreadPool(2, new ZetaThreadFactory("zeta-test-srv-call"));
    ExecutorService drainExecutor = Executors.newSingleThreadExecutor(new ZetaThreadFactory("zeta-test-srv-drain"));
    GrpcWorkerServer server = GrpcWorkerServerTestAccess.inProcess(
      serverName,
      TUNING,
      "order",
      callExecutor,
      drainExecutor
    );
    try {
      assertThat(server.port()).isEqualTo(-1);
      server.stopAccepting();
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> {});
      assertThatThrownBy(() -> server.on(WireFrame.Tag.REPORT, (tenant, frame) -> {})).isInstanceOf(
        IllegalStateException.class
      );
      assertThatThrownBy(() -> server.on(WireFrame.Tag.SUBSCRIBE, (tenant, frame) -> {})).isInstanceOf(
        IllegalArgumentException.class
      );
      assertThatThrownBy(() -> server.on(null, (tenant, frame) -> {})).isInstanceOf(NullPointerException.class);
      assertThatThrownBy(() -> server.on(WireFrame.Tag.SYNC, null)).isInstanceOf(NullPointerException.class);

      server.start();
      server.start();
      assertThatThrownBy(() -> server.on(WireFrame.Tag.SYNC, (tenant, frame) -> {})).isInstanceOf(
        IllegalStateException.class
      );
      assertThatThrownBy(() -> server.onSessionOpened(null, null)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> server.onSubscriptionWidened(null)).isInstanceOf(IllegalStateException.class);

      server.close();
      server.close();
      assertThatThrownBy(server::start).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> server.on(WireFrame.Tag.SYNC, (tenant, frame) -> {})).isInstanceOf(
        IllegalStateException.class
      );
      assertThatThrownBy(() -> server.onSessionOpened(null, null)).isInstanceOf(IllegalStateException.class);
      assertThat(callExecutor.isShutdown()).isFalse();
      assertThat(drainExecutor.isShutdown()).isFalse();
    } finally {
      server.close();
      callExecutor.shutdownNow();
      drainExecutor.shutdownNow();
      callExecutor.awaitTermination(2, TimeUnit.SECONDS);
      drainExecutor.awaitTermination(2, TimeUnit.SECONDS);
    }
  }

  @Test
  void failedStartCleansUpAndAllowsSubsequentStart() throws Exception {
    AtomicBoolean failFirst = new AtomicBoolean(true);
    String serverName = InProcessServerBuilder.generateName();
    try (
      GrpcWorkerServer server = GrpcWorkerServerTestAccess.create(
        TUNING,
        "order",
        () -> {
          if (failFirst.getAndSet(false)) {
            throw new IllegalStateException("bind failed");
          }
          return InProcessServerBuilder.forName(serverName);
        },
        null,
        null
      )
    ) {
      assertThatThrownBy(server::start).isInstanceOf(IllegalStateException.class);
      server.start();
      assertThat(server.sessions().size()).isZero();
    }
  }

  @Test
  void tlsWatcherStartFailureShutsDownBoundServerAndAllowsRetry() throws Exception {
    AtomicBoolean failWatcher = new AtomicBoolean(true);
    String certPem = Files.readString(
      Path.of(getClass().getResource("/tls/rot-server-a1-cert.pem").toURI()),
      StandardCharsets.UTF_8
    );
    String keyPem = Files.readString(
      Path.of(getClass().getResource("/tls/rot-server-a1-key.pem").toURI()),
      StandardCharsets.UTF_8
    );
    SslBundle bundle = SslBundle.of(
      new PemSslStoreBundle(PemSslStoreDetails.forCertificate(certPem).withPrivateKey(keyPem), null)
    );
    DefaultSslBundleRegistry bundles = new DefaultSslBundleRegistry("worker-tls", bundle) {
      @Override
      public void addBundleUpdateHandler(String name, Consumer<SslBundle> updateHandler) {
        if (failWatcher.getAndSet(false)) {
          throw new IllegalStateException("tls watcher failed");
        }
        super.addBundleUpdateHandler(name, updateHandler);
      }
    };
    TransportProperties.Tls tls = new TransportProperties.Tls();
    tls.setEnabled(true);
    tls.setReload(true);
    tls.setBundle("worker-tls");
    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          List.of(),
          tls,
          bundles
        )
      )
    ) {
      assertThatThrownBy(server::start).isInstanceOf(IllegalStateException.class);
      assertThat(server.port()).isEqualTo(-1);

      server.start();
      assertThat(server.port()).isGreaterThan(0);
    }
  }

  @Test
  void stopAcceptingDropsInboundFramesWhileKeepingOpenDownlinkWritable() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    AtomicInteger reports = new AtomicInteger();
    CountDownLatch firstDelivered = new CountDownLatch(1);
    BlockingQueue<WireFrame> downlinkFrames = new LinkedBlockingQueue<>();
    try (GrpcWorkerServer server = GrpcWorkerServerTestAccess.inProcess(serverName, TUNING, "order", null, null)) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> {
        reports.incrementAndGet();
        firstDelivered.countDown();
      });
      server.start();
      ManagedChannel channel = channel(serverName, "order", "app-1");
      try {
        ClientCalls.asyncServerStreamingCall(
          channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
          WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
          inboxObserver(downlinkFrames)
        );
        Await.until(() -> server.sessions().size() == 1);

        CountDownLatch acked = new CountDownLatch(1);
        AtomicReference<TransportMethods.Ack> ack = new AtomicReference<>();
        ClientCallStreamObserver<WireFrame> uplink = openUplink(channel, ackObserver(ack, acked));
        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }));
        assertThat(firstDelivered.await(5, TimeUnit.SECONDS)).isTrue();

        server.stopAccepting();
        server.stopAccepting();

        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 2 }));
        uplink.onCompleted();
        assertThat(acked.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(ack.get().accepted()).isEqualTo(1);
        assertThat(reports.get()).isEqualTo(1);

        assertThat(server.broadcast(new WireFrame(new byte[] { WireFrame.TAG_DECISION, 9 }))).isEqualTo(1);
        WireFrame delivered = downlinkFrames.poll(5, TimeUnit.SECONDS);
        assertThat(delivered).isNotNull();
        assertThat(delivered.tag()).isEqualTo(WireFrame.TAG_DECISION);
      } finally {
        shutdown(channel);
      }
    }
  }

  @Test
  void liveAdditiveSubscribeWidensSessionAndFiresHookWithTargetAndRejectsInvalidFlags() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    AtomicInteger widenedCount = new AtomicInteger();
    AtomicReference<FrameSender.Target> widenedTarget = new AtomicReference<>();
    BlockingQueue<WireFrame> inbox = new LinkedBlockingQueue<>();
    try (GrpcWorkerServer server = GrpcWorkerServerTestAccess.inProcess(serverName, TUNING, "order", null, null)) {
      server.onSubscriptionWidened((tenant, target) -> {
        widenedCount.incrementAndGet();
        widenedTarget.set(target);
        target.send(new WireFrame(new byte[] { WireFrame.TAG_HOT_SNAPSHOT, 4 }));
      });
      server.start();
      ManagedChannel channel = channel(serverName, "order", "app-1");
      try {
        CountDownLatch badDownlinkDone = new CountDownLatch(1);
        AtomicReference<Throwable> badDownlinkError = new AtomicReference<>();
        ClientCalls.asyncServerStreamingCall(
          channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
          WireCodec.encodeSubscribe(PrefixSubscription.of("orders:"), true),
          new StreamObserver<>() {
            @Override
            public void onNext(WireFrame frame) {}

            @Override
            public void onError(Throwable t) {
              badDownlinkError.set(t);
              badDownlinkDone.countDown();
            }

            @Override
            public void onCompleted() {
              badDownlinkDone.countDown();
            }
          }
        );
        assertThat(badDownlinkDone.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(Status.fromThrowable(badDownlinkError.get()).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);

        ClientCalls.asyncServerStreamingCall(
          channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
          WireCodec.encodeSubscribe(PrefixSubscription.of("orders:"), false),
          inboxObserver(inbox)
        );
        Await.until(() -> server.sessions().size() == 1);
        assertThat(server.sessions().hasSubscriberFor("orders:1")).isTrue();
        assertThat(server.sessions().hasSubscriberFor("pay:1")).isFalse();

        CountDownLatch acked = new CountDownLatch(1);
        AtomicReference<TransportMethods.Ack> ack = new AtomicReference<>();
        ClientCallStreamObserver<WireFrame> uplink = openUplink(channel, ackObserver(ack, acked));
        uplink.onNext(WireCodec.encodeSubscribe(PrefixSubscription.of("only:"), false));
        uplink.onNext(WireCodec.encodeSubscribe(PrefixSubscription.of("pay:"), true));
        Await.until(() -> widenedCount.get() == 1);
        assertThat(widenedTarget.get()).isNotNull();
        assertThat(widenedTarget.get().subscription()).isEqualTo(PrefixSubscription.of("orders:", "pay:"));
        assertThat(pollTag(inbox, WireFrame.TAG_HOT_SNAPSHOT)).isNotNull();
        assertThat(server.sessions().hasSubscriberFor("orders:1")).isTrue();
        assertThat(server.sessions().hasSubscriberFor("pay:1")).isTrue();
        assertThat(server.sessions().hasSubscriberFor("only:1")).isFalse();
        uplink.onCompleted();
        assertThat(acked.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(ack.get().accepted()).isEqualTo(1);
      } finally {
        shutdown(channel);
      }
    }
  }

  @Test
  void greetingHookIsolationAndBroadcastExcludeWorkAcrossSessions() throws Exception {
    WireFrame greeting = WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(7L, "worker-0", 1L));
    WireFrame snapshot = new WireFrame(new byte[] { WireFrame.TAG_HOT_SNAPSHOT, 3 });
    try (
      GrpcCluster cluster = GrpcCluster.builder()
        .workers(1)
        .apps(2)
        .workerSessionOpened(
          0,
          () -> greeting,
          sender -> {
            sender.send(snapshot);
            throw new IllegalStateException("hook failure must not kill session");
          }
        )
        .start()
    ) {
      cluster.awaitConnected();
      WireFrame app0First = cluster.appInbox(0).poll(5, TimeUnit.SECONDS);
      WireFrame app0Second = cluster.appInbox(0).poll(5, TimeUnit.SECONDS);
      assertThat(app0First).isNotNull();
      assertThat(app0Second).isNotNull();
      assertThat(app0First.tag()).isEqualTo(WireFrame.TAG_HEARTBEAT);
      assertThat(app0Second.tag()).isEqualTo(WireFrame.TAG_HOT_SNAPSHOT);

      assertThat(
        cluster
          .worker(0)
          .broadcast("order", new WireFrame(new byte[] { WireFrame.TAG_SYNC, 5 }), cluster.appInstanceId(0))
      ).isEqualTo(1);
      WireFrame app1Third = pollTag(cluster.appInbox(1), WireFrame.TAG_SYNC);
      assertThat(app1Third).isNotNull();
      assertThat(cluster.appInbox(0)).isEmpty();
    }
  }

  @Test
  void handlerFailureAndUnregisteredTagKeepUplinkOpenAndMissingHandshakeReturnsInvalidArgument() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    AtomicInteger handled = new AtomicInteger();
    try (GrpcWorkerServer server = GrpcWorkerServerTestAccess.inProcess(serverName, TUNING, "order", null, null)) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> {
        if (handled.incrementAndGet() == 1) {
          throw new IllegalStateException("poison frame");
        }
      });
      server.start();
      ManagedChannel valid = channel(serverName, "order", "app-1");
      try {
        CountDownLatch acked = new CountDownLatch(1);
        AtomicReference<TransportMethods.Ack> ack = new AtomicReference<>();
        ClientCallStreamObserver<WireFrame> uplink = openUplink(valid, ackObserver(ack, acked));
        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }));
        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_SYNC, 2 }));
        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 3 }));
        uplink.onCompleted();

        assertThat(acked.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(handled.get()).isEqualTo(2);
        assertThat(ack.get().accepted()).isEqualTo(1);
      } finally {
        shutdown(valid);
      }

      assertHandshakeRejected(serverName, HandshakeFaultInterceptor.missingAppName());
      assertHandshakeRejected(serverName, HandshakeFaultInterceptor.missingGroup());
      assertHandshakeRejected(serverName, HandshakeFaultInterceptor.missingInstanceId());
      assertHandshakeRejected(serverName, HandshakeFaultInterceptor.blankInstanceId());
    }
  }

  private static void assertHandshakeRejected(String serverName, ClientInterceptor interceptor) throws Exception {
    ManagedChannel channel = InProcessChannelBuilder.forName(serverName)
      .directExecutor()
      .intercept(interceptor)
      .intercept(
        MetadataUtils.newAttachHeadersInterceptor(
          TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, "app-1")
        )
      )
      .build();
    try {
      CountDownLatch done = new CountDownLatch(1);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      ClientCalls.asyncServerStreamingCall(
        channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
        WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
        new StreamObserver<>() {
          @Override
          public void onNext(WireFrame frame) {}

          @Override
          public void onError(Throwable t) {
            failure.set(t);
            done.countDown();
          }

          @Override
          public void onCompleted() {
            done.countDown();
          }
        }
      );
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(Status.fromThrowable(failure.get()).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    } finally {
      shutdown(channel);
    }
  }

  private static WireFrame pollTag(BlockingQueue<WireFrame> queue, byte tag) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (System.nanoTime() < deadline) {
      WireFrame frame = queue.poll(50, TimeUnit.MILLISECONDS);
      if (frame != null && frame.tag() == tag) {
        return frame;
      }
    }
    return null;
  }

  private static ManagedChannel channel(String serverName, String appName, String instanceId) {
    return InProcessChannelBuilder.forName(serverName)
      .directExecutor()
      .intercept(
        MetadataUtils.newAttachHeadersInterceptor(
          TransportMethods.handshakeHeaders(appName, ZetaAppProperties.DEFAULT_GROUP, instanceId)
        )
      )
      .build();
  }

  private static ClientCallStreamObserver<WireFrame> openUplink(
    ManagedChannel channel,
    StreamObserver<TransportMethods.Ack> observer
  ) {
    return (ClientCallStreamObserver<WireFrame>) ClientCalls.asyncClientStreamingCall(
      channel.newCall(TransportMethods.UPLINK, CallOptions.DEFAULT),
      observer
    );
  }

  private static StreamObserver<TransportMethods.Ack> ackObserver(
    AtomicReference<TransportMethods.Ack> ack,
    CountDownLatch done
  ) {
    return new StreamObserver<>() {
      @Override
      public void onNext(TransportMethods.Ack value) {
        ack.set(value);
      }

      @Override
      public void onError(Throwable t) {
        done.countDown();
      }

      @Override
      public void onCompleted() {
        done.countDown();
      }
    };
  }

  private static StreamObserver<WireFrame> inboxObserver(BlockingQueue<WireFrame> inbox) {
    return new StreamObserver<>() {
      @Override
      public void onNext(WireFrame frame) {
        inbox.add(frame);
      }

      @Override
      public void onError(Throwable t) {}

      @Override
      public void onCompleted() {}
    };
  }

  private static void shutdown(ManagedChannel channel) {
    channel.shutdownNow();
    try {
      channel.awaitTermination(2, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
