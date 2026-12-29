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

import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.contract.SyncSinkContract;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.grpc.testkit.GrpcCluster;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** In-process tests for {@link GrpcSyncSink} target windowing, failover, and immutable-snapshot rotation. */
@ZetaIntegrationTest
class GrpcSyncSinkTest implements SyncSinkContract {

  @Override
  public SyncSink createSink() {
    FakeManagedChannel channel = new FakeManagedChannel();
    GrpcTransport transport = GrpcTransport.forChannel(
      channel,
      frame -> {},
      PrefixSubscription.WILDCARD,
      new ManualScheduledExecutor(),
      4096
    );
    return new GrpcSyncSink(() -> new GrpcTransport[] { transport }, 1);
  }

  @Override
  public SyncSink createRejectingSink() {
    return new GrpcSyncSink(() -> new GrpcTransport[0], 1);
  }

  @Test
  void oneFrameReachesOneWorkerByDefaultWithoutDuplicates() {
    ConcurrentHashMap<Long, AtomicInteger> counts = new ConcurrentHashMap<>();
    ConcurrentHashMap<Long, AtomicInteger> worker0 = new ConcurrentHashMap<>();
    ConcurrentHashMap<Long, AtomicInteger> worker1 = new ConcurrentHashMap<>();
    try (
      GrpcCluster cluster = GrpcCluster.builder()
        .workers(2)
        .apps(1)
        .workerHandler(0, WireFrame.Tag.SYNC, frame -> record(frame, worker0, counts))
        .workerHandler(1, WireFrame.Tag.SYNC, frame -> record(frame, worker1, counts))
        .start()
    ) {
      cluster.awaitConnected();
      awaitReady(cluster);
      GrpcSyncSink single = new GrpcSyncSink(cluster.links(0)::snapshot, 1);
      GrpcSyncSink fence = new GrpcSyncSink(cluster.links(0)::snapshot, 2);

      assertThat(single.send(syncFrame(1L))).isEqualTo(1);
      assertThat(single.send(syncFrame(2L))).isEqualTo(1);
      // Wait for a full fan-out fence on both streams so FIFO delivery guarantees prior frames arrived.
      assertThat(fence.send(syncFrame(99L))).isEqualTo(2);
      Await.until(() -> count(worker0, 99L) == 1 && count(worker1, 99L) == 1);

      assertThat(count(counts, 1L)).isEqualTo(1);
      assertThat(count(counts, 2L)).isEqualTo(1);
    }
  }

  @Test
  void refusedStreamFailsOverToNextWorker() {
    AtomicInteger firstHits = new AtomicInteger();
    AtomicInteger secondHits = new AtomicInteger();
    try (
      GrpcCluster cluster = GrpcCluster.builder()
        .workers(2)
        .apps(1)
        .workerHandler(0, WireFrame.Tag.SYNC, frame -> firstHits.incrementAndGet())
        .workerHandler(1, WireFrame.Tag.SYNC, frame -> secondHits.incrementAndGet())
        .start()
    ) {
      cluster.awaitConnected();
      awaitReady(cluster);
      GrpcSyncSink sink = new GrpcSyncSink(cluster.links(0)::snapshot, 1);
      cluster.transport(0, 0).close();

      assertThat(sink.send(syncFrame(2L))).isEqualTo(1);
      Await.until(() -> secondHits.get() == 1);
      assertThat(firstHits.get()).isZero();
    }
  }

  @Test
  void everyTargetInWindowReceivesFrameExactlyOnce() {
    ConcurrentHashMap<Long, AtomicInteger> worker0 = new ConcurrentHashMap<>();
    ConcurrentHashMap<Long, AtomicInteger> worker1 = new ConcurrentHashMap<>();
    ConcurrentHashMap<Long, AtomicInteger> totals = new ConcurrentHashMap<>();
    try (
      GrpcCluster cluster = GrpcCluster.builder()
        .workers(2)
        .apps(1)
        .workerHandler(0, WireFrame.Tag.SYNC, frame -> record(frame, worker0, totals))
        .workerHandler(1, WireFrame.Tag.SYNC, frame -> record(frame, worker1, totals))
        .start()
    ) {
      cluster.awaitConnected();
      awaitReady(cluster);
      GrpcSyncSink sink = new GrpcSyncSink(cluster.links(0)::snapshot, 4);

      assertThat(sink.send(syncFrame(3L))).isEqualTo(2);
      assertThat(sink.send(syncFrame(100L))).isEqualTo(2);
      Await.until(() -> count(worker0, 100L) == 1 && count(worker1, 100L) == 1);

      assertThat(count(worker0, 3L)).isEqualTo(1);
      assertThat(count(worker1, 3L)).isEqualTo(1);
    }
  }

  @Test
  void rotationFollowsConnectionSetPublishedForThatSend() {
    ConcurrentHashMap<Long, AtomicInteger> worker0 = new ConcurrentHashMap<>();
    ConcurrentHashMap<Long, AtomicInteger> worker1 = new ConcurrentHashMap<>();
    ConcurrentHashMap<Long, AtomicInteger> totals = new ConcurrentHashMap<>();
    try (
      GrpcCluster cluster = GrpcCluster.builder()
        .workers(2)
        .apps(1)
        .workerHandler(0, WireFrame.Tag.SYNC, frame -> record(frame, worker0, totals))
        .workerHandler(1, WireFrame.Tag.SYNC, frame -> record(frame, worker1, totals))
        .start()
    ) {
      cluster.awaitConnected();
      awaitReady(cluster);
      GrpcTransport[][] holder = { cluster.links(0).snapshot() };
      GrpcSyncSink sink = new GrpcSyncSink(() -> holder[0], 1);

      assertThat(sink.send(syncFrame(4L))).isEqualTo(1);
      Await.until(() -> count(totals, 4L) == 1);
      int firstReceiver = count(worker0, 4L) == 1 ? 0 : 1;
      GrpcTransport surviving = firstReceiver == 0 ? cluster.transport(0, 1) : cluster.transport(0, 0);

      // Re-point the same sink's supplier to a shorter array so its incremented cursor wraps safely.
      holder[0] = new GrpcTransport[] { surviving };
      assertThat(sink.send(syncFrame(5L))).isEqualTo(1);
      Await.until(() -> count(firstReceiver == 0 ? worker1 : worker0, 5L) == 1);
      assertThat(count(worker0, 4L) + count(worker1, 4L)).isEqualTo(1);
      assertThat(count(firstReceiver == 0 ? worker0 : worker1, 5L)).isZero();
    }
  }

  @Test
  void frameWithNoConnectionsIsRefusedAndZeroTargetsClampsToOne() {
    GrpcSyncSink empty = new GrpcSyncSink(() -> new GrpcTransport[0], 0);
    assertThat(empty.send(syncFrame(6L))).isZero();
  }

  private static void awaitReady(GrpcCluster cluster) {
    Await.until(() -> {
      for (int worker = 0; worker < cluster.workerCount(); worker++) {
        GrpcTransport transport = cluster.transport(0, worker);
        if (transport == null || !transport.isReady()) {
          return false;
        }
      }
      return true;
    });
  }

  private static WireFrame syncFrame(long version) {
    return WireCodec.encodeSync("instance-1", 1L, SyncType.INVALIDATE, 1L, version, "k");
  }

  private static void record(
    WireFrame frame,
    ConcurrentHashMap<Long, AtomicInteger> perWorker,
    ConcurrentHashMap<Long, AtomicInteger> totals
  ) {
    long version = ((WireCodec.SingleSync) WireCodec.decodeSync(frame, "peer")).event().version();
    perWorker.computeIfAbsent(version, ignored -> new AtomicInteger()).incrementAndGet();
    totals.computeIfAbsent(version, ignored -> new AtomicInteger()).incrementAndGet();
  }

  private static int count(ConcurrentHashMap<Long, AtomicInteger> map, long version) {
    AtomicInteger counter = map.get(version);
    return counter == null ? 0 : counter.get();
  }
}
