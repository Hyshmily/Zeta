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
package io.github.hyshmily.zeta.transport.grpc.app;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServerTestAccess;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/** Direct unit and in-process tests for {@link GrpcTransport} ownership, framing, guards, subscriptions, and backoff. */
@ZetaIntegrationTest
class GrpcTransportDirectTest {

  private static final int MAX_FRAME = 1024;

  @Test
  void forChannelDoesNotShutDownCallerChannelOnClose() throws Exception {
    FakeManagedChannel fake = new FakeManagedChannel();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    GrpcTransport fakeTransport = GrpcTransport.forChannel(
      fake,
      frame -> {},
      PrefixSubscription.WILDCARD,
      scheduler,
      MAX_FRAME
    );
    fakeTransport.close();
    fakeTransport.close();

    assertThat(fake.shutdownCalls()).isZero();
    assertThat(fake.shutdownNowCalls()).isZero();
    assertThat(fake.isShutdown()).isFalse();
    assertThat(fake.latestUplink().halfClosed()).isTrue();
    assertThat(fake.latestDownlink().cancelled()).isTrue();

    String serverName = InProcessServerBuilder.generateName();
    TransportTuning tuning = tuning(MAX_FRAME);
    try (GrpcWorkerServer server = GrpcWorkerServerTestAccess.inProcess(serverName, tuning, "order", null, null)) {
      server.start();
      ManagedChannel real = InProcessChannelBuilder.forName(serverName)
        .directExecutor()
        .maxInboundMessageSize(MAX_FRAME)
        .intercept(
          MetadataUtils.newAttachHeadersInterceptor(
            TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, "app-1")
          )
        )
        .build();
      try {
        GrpcTransport transport = GrpcTransport.forChannel(
          real,
          frame -> {},
          PrefixSubscription.WILDCARD,
          scheduler,
          MAX_FRAME
        );
        Await.until(transport::isConnected);
        transport.close();
        assertThat(real.isShutdown()).isFalse();
        assertThat(real.isTerminated()).isFalse();
      } finally {
        real.shutdownNow();
        real.awaitTermination(2, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  void oversizedFrameReturnsFalseWithoutClosingStreamAndLogsWarnOnce() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    Logger logger = (Logger) LoggerFactory.getLogger(GrpcTransport.class);
    ThreadWarnAppender appender = new ThreadWarnAppender(Thread.currentThread().getId());
    appender.start();
    logger.addAppender(appender);
    try (
      GrpcWorkerServer server = GrpcWorkerServerTestAccess.inProcess(serverName, tuning(MAX_FRAME), "order", null, null)
    ) {
      server.start();
      ManagedChannel channel = InProcessChannelBuilder.forName(serverName)
        .directExecutor()
        .maxInboundMessageSize(MAX_FRAME)
        .intercept(
          MetadataUtils.newAttachHeadersInterceptor(
            TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, "app-1")
          )
        )
        .build();
      GrpcTransport transport = GrpcTransport.forChannel(
        channel,
        frame -> {},
        PrefixSubscription.WILDCARD,
        scheduler,
        MAX_FRAME
      );
      try {
        Await.until(transport::isReady);
        WireFrame oversized = frame(WireFrame.TAG_REPORT, MAX_FRAME + 1);
        assertThat(transport.send(oversized)).isFalse();
        assertThat(transport.send(oversized)).isFalse();
        assertThat(transport.send(oversized)).isFalse();
        assertThat(transport.isConnected()).isTrue();
        Await.until(() -> transport.send(frame(WireFrame.TAG_REPORT, 8)));
        assertThat(appender.warnings).hasSize(1);
        assertThat(appender.warnings.get(0).getFormattedMessage()).contains("Refusing uplink frames over");
      } finally {
        transport.close();
        channel.shutdownNow();
        channel.awaitTermination(2, TimeUnit.SECONDS);
      }
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void lazySupplierIsSkippedWhenChannelOrStreamIsUnready() {
    FakeManagedChannel channel = new FakeManagedChannel();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    AtomicInteger encoded = new AtomicInteger();
    try (
      GrpcTransport transport = GrpcTransport.forChannel(
        channel,
        frame -> {},
        PrefixSubscription.WILDCARD,
        scheduler,
        MAX_FRAME
      )
    ) {
      channel.state(ConnectivityState.CONNECTING);
      assertThat(transport.send(() -> frame(WireFrame.TAG_REPORT, encoded.incrementAndGet()))).isFalse();
      assertThat(encoded.get()).isZero();

      channel.state(ConnectivityState.READY);
      channel.uplinkReady(false);
      assertThat(transport.send(() -> frame(WireFrame.TAG_REPORT, encoded.incrementAndGet()))).isFalse();
      assertThat(encoded.get()).isZero();

      channel.uplinkReady(true);
      assertThat(transport.send(() -> frame(WireFrame.TAG_REPORT, encoded.incrementAndGet()))).isTrue();
      assertThat(encoded.get()).isEqualTo(1);

      transport.close();
      assertThat(transport.send(() -> frame(WireFrame.TAG_REPORT, encoded.incrementAndGet()))).isFalse();
      assertThat(encoded.get()).isEqualTo(1);
    }
  }

  @Test
  void generationGuardIgnoresStaleFramesAndClosesAndResetsAttemptOnLiveFrame() {
    FakeManagedChannel channel = new FakeManagedChannel();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    List<WireFrame> received = new ArrayList<>();
    try (
      GrpcTransport transport = GrpcTransport.forChannel(
        channel,
        received::add,
        PrefixSubscription.WILDCARD,
        scheduler,
        MAX_FRAME
      )
    ) {
      FakeManagedChannel.FakeClientCall<WireFrame, WireFrame> firstDownlink = channel.latestDownlink();
      FakeManagedChannel.FakeClientCall<WireFrame, TransportMethods.Ack> firstUplink = channel.latestUplink();

      firstUplink.closeFromServer(Status.UNAVAILABLE);
      assertThat(scheduler.pendingCount()).isEqualTo(1);
      scheduler.runNext();

      FakeManagedChannel.FakeClientCall<WireFrame, WireFrame> secondDownlink = channel.latestDownlink();
      assertThat(secondDownlink).isNotSameAs(firstDownlink);

      firstDownlink.deliver(frame(WireFrame.TAG_DECISION, 1));
      firstDownlink.closeFromServer(Status.UNAVAILABLE);
      assertThat(received).isEmpty();
      assertThat(scheduler.pendingCount()).isZero();
      assertThat(transport.isConnected()).isTrue();

      WireFrame live = frame(WireFrame.TAG_DECISION, 2);
      secondDownlink.deliver(live);
      assertThat(received).containsExactly(live);

      transport.close();
      secondDownlink.deliver(frame(WireFrame.TAG_DECISION, 3));
      assertThat(received).hasSize(1);
    }
  }

  @Test
  void backoffStaysWithinItsJitteredBoundsAndResetsAfterLiveFrameAndTransientFailure() {
    FakeManagedChannel channel = new FakeManagedChannel();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    try (
      GrpcTransport transport = GrpcTransport.forChannel(
        channel,
        frame -> {},
        PrefixSubscription.WILDCARD,
        scheduler,
        MAX_FRAME
      )
    ) {
      for (int attempt = 0; attempt < 9; attempt++) {
        long base = Math.min(10_000L, 250L << Math.min(attempt, 8));
        long span = base / 2L;
        long floor = base >= 10_000L ? 10_000L - span : base;
        channel.latestDownlink().closeFromServer(Status.UNAVAILABLE);
        channel.state(attempt == 2 ? ConnectivityState.TRANSIENT_FAILURE : ConnectivityState.READY);
        scheduler.runNext();
        long delay = scheduler.recordedDelaysMillis().get(attempt);
        assertThat(delay)
          .as("attempt %d delay", attempt)
          .isBetween(floor, Math.min(10_000L, floor + span));
      }
      assertThat(scheduler.recordedDelaysMillis()).allMatch(delay -> delay <= 10_000L);
      assertThat(channel.resetBackoffCalls()).isEqualTo(1);

      channel.latestDownlink().deliver(frame(WireFrame.TAG_HEARTBEAT, 4));
      channel.latestUplink().closeFromServer(Status.UNAVAILABLE);
      long resetDelay = scheduler.recordedDelaysMillis().get(scheduler.recordedDelaysMillis().size() - 1);
      assertThat(resetDelay).isBetween(250L, 375L);

      transport.close();
      assertThat(scheduler.pendingCount()).isZero();
    }
  }

  @Test
  void persistentStreamRefusalsAreLoggedAtWarnOnBothPlanes() {
    Logger logger = (Logger) LoggerFactory.getLogger(GrpcTransport.class);
    for (Status.Code code : List.of(
      Status.Code.PERMISSION_DENIED,
      Status.Code.UNAUTHENTICATED,
      Status.Code.UNIMPLEMENTED,
      Status.Code.RESOURCE_EXHAUSTED
    )) {
      FakeManagedChannel channel = new FakeManagedChannel();
      ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
      GrpcTransport transport = GrpcTransport.forChannel(
        channel,
        frame -> {},
        PrefixSubscription.WILDCARD,
        scheduler,
        MAX_FRAME
      );
      ThreadWarnAppender appender = new ThreadWarnAppender(Thread.currentThread().getId());
      appender.start();
      logger.addAppender(appender);
      try {
        channel.latestUplink().closeFromServer(Status.fromCode(code).withDescription("refused by peer"));
        channel.latestDownlink().closeFromServer(Status.fromCode(code).withDescription("refused by peer"));

        assertThat(appender.warnings).hasSize(2);
        assertThat(appender.warnings.get(0).getFormattedMessage())
          .contains("Uplink rejected by Worker")
          .contains(code.name());
        assertThat(appender.warnings.get(1).getFormattedMessage())
          .contains("Downlink rejected by Worker")
          .contains(code.name());
      } finally {
        logger.detachAppender(appender);
        appender.stop();
        transport.close();
      }
    }
  }

  @Test
  void closeWhileNotReadyCancelsUplinkAndSendFailureTriggersSingleReconnect() {
    FakeManagedChannel notReady = new FakeManagedChannel();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    GrpcTransport transport = GrpcTransport.forChannel(
      notReady,
      frame -> {},
      PrefixSubscription.WILDCARD,
      scheduler,
      MAX_FRAME
    );
    notReady.state(ConnectivityState.CONNECTING);
    transport.close();
    assertThat(notReady.latestUplink().cancelled()).isTrue();
    assertThat(notReady.latestUplink().halfClosed()).isFalse();

    FakeManagedChannel failing = new FakeManagedChannel();
    ManualScheduledExecutor failingScheduler = new ManualScheduledExecutor();
    try (
      GrpcTransport failingTransport = GrpcTransport.forChannel(
        failing,
        frame -> {},
        PrefixSubscription.WILDCARD,
        failingScheduler,
        MAX_FRAME
      )
    ) {
      failing.failSend(new IllegalStateException("broken pipe"));
      assertThat(failingTransport.send(frame(WireFrame.TAG_REPORT, 4))).isFalse();
      assertThat(failingTransport.isConnected()).isFalse();
      assertThat(failingScheduler.pendingCount()).isEqualTo(1);
    }
  }

  @Test
  void rejectedReconnectResetsFlagAndOpenAfterCloseIsNoOp() {
    FakeManagedChannel channel = new FakeManagedChannel();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    scheduler.rejectAll(true);
    try (
      GrpcTransport transport = GrpcTransport.forChannel(
        channel,
        frame -> {},
        PrefixSubscription.WILDCARD,
        scheduler,
        MAX_FRAME
      )
    ) {
      channel.latestDownlink().closeFromServer(Status.UNAVAILABLE);
      assertThat(transport.isConnected()).isFalse();
      assertThat(scheduler.pendingCount()).isZero();

      scheduler.rejectAll(false);
      transport.open();
      channel.latestDownlink().closeFromServer(Status.UNAVAILABLE);
      assertThat(scheduler.pendingCount()).isEqualTo(1);

      transport.close();
      int uplinksAfterClose = channel.uplinks().size();
      transport.open();
      assertThat(channel.uplinks()).hasSize(uplinksAfterClose);
      assertThat(transport.awaitClose(System.nanoTime() - 1L)).isFalse();
      transport.forceClose();
    }
  }

  @Test
  void downlinkListenerRuntimeExceptionDoesNotDropSubsequentFrames() {
    FakeManagedChannel channel = new FakeManagedChannel();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    AtomicInteger calls = new AtomicInteger();
    Logger logger = (Logger) LoggerFactory.getLogger(GrpcTransport.class);
    ThreadWarnAppender appender = new ThreadWarnAppender(Thread.currentThread().getId());
    appender.start();
    logger.addAppender(appender);
    try (
      GrpcTransport transport = GrpcTransport.forChannel(
        channel,
        frame -> {
          if (calls.incrementAndGet() == 1) {
            throw new IllegalStateException("listener boom");
          }
        },
        PrefixSubscription.WILDCARD,
        scheduler,
        MAX_FRAME
      )
    ) {
      channel.latestDownlink().deliver(frame(WireFrame.TAG_DECISION, 4));
      channel.latestDownlink().deliver(frame(WireFrame.TAG_DECISION, 5));
      assertThat(calls.get()).isEqualTo(2);
      assertThat(appender.warnings).hasSize(1);
      assertThat(appender.warnings.get(0).getFormattedMessage()).contains("Downlink listener failed");
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void subscriptionUpdateWaitsForDownlinkConfirmAndUplinkReadinessThenRetriesAcrossReconnect() {
    FakeManagedChannel channel = new FakeManagedChannel();
    channel.uplinkReady(false);
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    PrefixSubscription initial = PrefixSubscription.of("orders:");
    try (GrpcTransport transport = GrpcTransport.forChannel(channel, frame -> {}, initial, scheduler, MAX_FRAME)) {
      assertThat(channel.latestDownlink().sent())
        .singleElement()
        .satisfies(frame ->
          assertThat(WireCodec.decodeSubscribe(frame)).isEqualTo(new WireCodec.SubscribeMessage(initial, false))
        );

      transport.updateSubscription(PrefixSubscription.WILDCARD);
      assertThat(channel.latestUplink().sent()).isEmpty();

      channel.latestDownlink().deliver(frame(WireFrame.TAG_HEARTBEAT, 4));
      assertThat(channel.latestUplink().sent()).isEmpty();

      channel.uplinkReady(true);
      channel.latestUplink().fireOnReady();
      assertThat(channel.latestUplink().sent())
        .singleElement()
        .satisfies(frame ->
          assertThat(WireCodec.decodeSubscribe(frame)).isEqualTo(
            new WireCodec.SubscribeMessage(PrefixSubscription.WILDCARD, true)
          )
        );

      channel.latestUplink().fireOnReady();
      assertThat(channel.latestUplink().sent()).hasSize(1);

      channel.latestDownlink().closeFromServer(Status.UNAVAILABLE);
      scheduler.runNext();
      assertThat(channel.latestDownlink().sent())
        .singleElement()
        .satisfies(frame ->
          assertThat(WireCodec.decodeSubscribe(frame)).isEqualTo(
            new WireCodec.SubscribeMessage(PrefixSubscription.WILDCARD, false)
          )
        );
    }
  }

  private static TransportTuning tuning(int maxInbound) {
    return new TransportTuning(maxInbound, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 22_500L, 0L);
  }

  private static WireFrame frame(byte tag, int size) {
    byte[] bytes = new byte[size];
    bytes[0] = tag;
    return new WireFrame(bytes);
  }

  private static final class ThreadWarnAppender extends AppenderBase<ILoggingEvent> {

    private final List<ILoggingEvent> warnings = new CopyOnWriteArrayList<>();
    private final long ownerThreadId;

    private ThreadWarnAppender(long ownerThreadId) {
      this.ownerThreadId = ownerThreadId;
    }

    @Override
    protected void append(ILoggingEvent event) {
      if (Thread.currentThread().getId() == ownerThreadId && event.getLevel().isGreaterOrEqual(Level.WARN)) {
        warnings.add(event);
      }
    }
  }
}
