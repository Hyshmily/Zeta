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

import io.github.hyshmily.zeta.sync.local.SyncType;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Pins the sync target window: one frame reaches one Worker by default, a refused stream fails over
 * to the next Worker instead of losing the message, and every frame walks the connection set the
 * links published for that send rather than a view that a concurrent refresh can shift.
 */
class GrpcSyncSinkTest {

  private final AtomicInteger firstHits = new AtomicInteger();
  private final AtomicInteger secondHits = new AtomicInteger();
  private GrpcWorkerServer first;
  private GrpcWorkerServer second;
  private GrpcTransport firstTransport;
  private GrpcTransport secondTransport;
  private GrpcTransport[] members = new GrpcTransport[0];

  @AfterEach
  void tearDown() {
    if (firstTransport != null) {
      firstTransport.close();
    }
    if (secondTransport != null) {
      secondTransport.close();
    }
    if (first != null) {
      first.close();
    }
    if (second != null) {
      second.close();
    }
  }

  @Test
  void oneFrameReachesOneWorkerByDefault() throws Exception {
    startBoth();
    GrpcSyncSink sink = sink(1);

    sink.send(syncFrame(1L));

    await(() -> firstHits.get() + secondHits.get() == 1);
    Thread.sleep(200);
    assertThat(firstHits.get() + secondHits.get()).isEqualTo(1);
  }

  @Test
  void aRefusedStreamFailsOverToTheNextWorker() throws Exception {
    startBoth();
    GrpcSyncSink sink = sink(1);
    firstTransport.close();

    sink.send(syncFrame(2L));

    await(() -> secondHits.get() == 1);
    assertThat(firstHits.get()).isZero();
  }

  @Test
  void everyTargetInTheWindowReceivesTheFrameExactlyOnce() throws Exception {
    startBoth();
    GrpcSyncSink sink = sink(2);

    sink.send(syncFrame(3L));

    await(() -> firstHits.get() == 1 && secondHits.get() == 1);
    Thread.sleep(200);
    assertThat(firstHits.get()).isEqualTo(1);
    assertThat(secondHits.get()).isEqualTo(1);
  }

  @Test
  void aRotationFollowsTheConnectionSetPublishedForThatSend() throws Exception {
    startBoth();
    GrpcSyncSink sink = sink(1);

    sink.send(syncFrame(4L));
    await(() -> firstHits.get() == 1);
    // Discovery dropped the first Worker between the two sends; the next rotation starts over on
    // the shorter array instead of indexing the one it was built from.
    members = new GrpcTransport[] { secondTransport };

    sink.send(syncFrame(5L));

    await(() -> secondHits.get() == 1);
    assertThat(firstHits.get()).isEqualTo(1);
    assertThat(secondHits.get()).isEqualTo(1);
  }

  @Test
  void aFrameWithNoWorkerConnectionIsRefused() {
    GrpcSyncSink sink = sink(1);

    assertThatThrownBy(() -> sink.send(syncFrame(6L))).isInstanceOf(IllegalStateException.class);
  }

  private GrpcSyncSink sink(int targets) {
    return new GrpcSyncSink(() -> members, targets);
  }

  private void startBoth() throws Exception {
    first = new GrpcWorkerServer(0, TransportTuning.defaults().withFrameLimits(1 << 20, 64), "order");
    second = new GrpcWorkerServer(0, TransportTuning.defaults().withFrameLimits(1 << 20, 64), "order");
    first.on(WireFrame.TAG_SYNC, frame -> firstHits.incrementAndGet());
    second.on(WireFrame.TAG_SYNC, frame -> secondHits.incrementAndGet());
    first.start();
    second.start();
    firstTransport = connect(first);
    secondTransport = connect(second);
    members = new GrpcTransport[] { firstTransport, secondTransport };
    await(() -> firstTransport.isConnected() && secondTransport.isConnected());
  }

  private static WireFrame syncFrame(long version) {
    return WireCodec.encodeSync("order", "instance-1", 1L, SyncType.INVALIDATE, 1L, version, "k");
  }

  private static GrpcTransport connect(GrpcWorkerServer server) {
    return GrpcTransport.connect(
      "127.0.0.1",
      server.port(),
      new TransportMethods.Hello("order", "instance-1"),
      frame -> {}
    );
  }

  private static void await(BooleanSupplier condition) {
    long deadline = System.nanoTime() + 5_000_000_000L;
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      try {
        Thread.sleep(20L);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  @FunctionalInterface
  private interface BooleanSupplier {
    boolean getAsBoolean();
  }
}
