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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.testkit.contract.ReportSinkContract;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServerTestAccess;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Direct contract tests for {@link GrpcReportSink} over {@link GrpcTransport#forChannel}. */
@ZetaUnitTest
class GrpcReportSinkTest implements ReportSinkContract {

  private static final int MAX_FRAME = 1024;

  @Override
  public ReportSink createSink() {
    FakeManagedChannel channel = new FakeManagedChannel();
    GrpcTransport transport = GrpcTransport.forChannel(
      channel,
      frame -> {},
      PrefixSubscription.WILDCARD,
      new ManualScheduledExecutor(),
      MAX_FRAME
    );
    return new GrpcReportSink(id -> transport);
  }

  @Override
  public ReportSink createRejectingSink() {
    return new GrpcReportSink(id -> null);
  }

  @Test
  void missingTransportReturnsFalseWithoutThrowingOrRetrying() {
    AtomicInteger lookups = new AtomicInteger();
    GrpcReportSink sink = new GrpcReportSink(nodeId -> {
      lookups.incrementAndGet();
      return null;
    });

    assertThat(sink.publish("worker-missing", report("k", 1L))).isFalse();
    assertThat(lookups.get()).isEqualTo(1);
  }

  @Test
  void readyTransportPassesTrueAndSendsDecodedReportOverInProcessChannel() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    BlockingQueue<WireFrame> received = new LinkedBlockingQueue<>();
    TransportTuning tuning = new TransportTuning(MAX_FRAME, 16, 4096, 65_535, 30_000L, 10_000L, true, 22_500L, 0L);
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    try (GrpcWorkerServer server = GrpcWorkerServerTestAccess.inProcess(serverName, tuning, "order", null, null)) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> received.add(frame));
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
        Await.until(transport::isConnected);
        GrpcReportSink sink = new GrpcReportSink(id -> "worker-0".equals(id) ? transport : null);

        Await.until(() -> sink.publish("worker-0", report("hot-key", 42L)));

        WireFrame frame = received.poll(5, TimeUnit.SECONDS);
        assertThat(frame).isNotNull();
        ReportMessage decoded = WireCodec.decodeReport(frame, (ts, epoch, size) -> true);
        assertThat(decoded).isNotNull();
        assertThat(decoded.keys()).containsExactly("hot-key");
        assertThat(decoded.counts()).containsExactly(42L);
      } finally {
        transport.close();
        channel.shutdownNow();
        channel.awaitTermination(2, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  void disconnectedOrBackpressuredTransportSkipsEncodingAndNeverRetries() {
    FakeManagedChannel channel = new FakeManagedChannel();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    AtomicInteger lookups = new AtomicInteger();
    // Fails with NullPointerException only when WireCodec.encodeReport actually runs.
    ReportMessage encodingProbe = new ReportMessage(1L, 2L, 3L, new String[] { null }, new long[] { 1L }, 1);
    try (
      GrpcTransport transport = GrpcTransport.forChannel(
        channel,
        frame -> {},
        PrefixSubscription.WILDCARD,
        scheduler,
        MAX_FRAME
      )
    ) {
      GrpcReportSink sink = new GrpcReportSink(id -> {
        lookups.incrementAndGet();
        return transport;
      });
      channel.state(ConnectivityState.TRANSIENT_FAILURE);
      assertThat(sink.publish("worker-0", encodingProbe)).isFalse();

      channel.state(ConnectivityState.READY);
      channel.uplinkReady(false);
      assertThat(sink.publish("worker-0", encodingProbe)).isFalse();

      assertThat(lookups.get()).isEqualTo(2);
      assertThat(channel.latestUplink().sent()).isEmpty();
      assertThat(scheduler.recordedDelaysMillis()).isEmpty();

      channel.uplinkReady(true);
      assertThatThrownBy(() -> sink.publish("worker-0", encodingProbe)).isInstanceOf(NullPointerException.class);
    }
  }

  @Test
  void oversizedReportReturnsFalseAndSendFailureReturnsFalseWithoutRetrying() {
    FakeManagedChannel channel = new FakeManagedChannel();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    AtomicInteger lookups = new AtomicInteger();
    try (
      GrpcTransport transport = GrpcTransport.forChannel(
        channel,
        frame -> {},
        PrefixSubscription.WILDCARD,
        scheduler,
        MAX_FRAME
      )
    ) {
      GrpcReportSink sink = new GrpcReportSink(id -> {
        lookups.incrementAndGet();
        return transport;
      });
      assertThat(sink.publish("worker-0", report("k".repeat(MAX_FRAME + 128), 1L))).isFalse();
      assertThat(channel.latestUplink().sent()).isEmpty();
      assertThat(scheduler.recordedDelaysMillis()).isEmpty();

      channel.failSend(new IllegalStateException("stream broken"));
      assertThat(sink.publish("worker-0", report("small", 1L))).isFalse();
      assertThat(lookups.get()).isEqualTo(2);
      assertThat(scheduler.recordedDelaysMillis()).hasSize(1);
    }
  }

  private static ReportMessage report(String key, long count) {
    return new ReportMessage(1L, 2L, 3L, new String[] { key }, new long[] { count }, 1);
  }
}
