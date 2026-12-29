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
package io.github.hyshmily.zeta.reporting;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.counter.TideSnapshot;
import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.ReportSink;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Pins dual-reporting, cold-bootstrap single-target routing, and active-first non-blocking warming backpressure. */
@ZetaContractTest
class DefaultKeyReporterDualReportTest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(5);

  @Test
  void dualReportsOnlyMigratingKeysToWarmingWorkerAndTracksDualReportedKeys() {
    ClusterHealth health = new ClusterHealth(30_000L);
    ConsistentHashRing ring = new ConsistentHashRing(100);
    health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 1L, null, WorkerState.ACTIVE));
    health.onHeartbeat(new WorkerHeartbeatMessage(2L, "w2", 1L, null, WorkerState.WARMING));
    ConsistentHashRing.RingSnapshot snap = ring.reconcile(health);

    String migratingKey = findKey(snap, true);
    String activeOnlyKey = findKey(snap, false);
    List<String> w1Keys = new CopyOnWriteArrayList<>();
    List<String> w2Keys = new CopyOnWriteArrayList<>();
    ReportSink sink = (target, msg) -> {
      List<String> dest = "w1".equals(target) ? w1Keys : w2Keys;
      for (int i = 0; i < msg.size(); i++) {
        dest.add(msg.keys()[i]);
      }
      return true;
    };
    DefaultKeyReporter reporter = new DefaultKeyReporter(sink, "app", 64, 50, 1, ring, health);
    reporter.start();
    try {
      reporter.publishBatch(
        new TideSnapshot(new String[] { migratingKey, activeOnlyKey }, new long[] { 5L, 7L }, 2, 12L, 50L)
      );
      Await.until(() -> w1Keys.size() == 2 && w2Keys.size() == 1, AWAIT_TIMEOUT);

      assertThat(w1Keys).containsExactlyInAnyOrder(migratingKey, activeOnlyKey);
      assertThat(w2Keys).containsExactly(migratingKey);
      assertThat(reporter.routingStats().dualReportedKeys()).isEqualTo(1L);
    } finally {
      reporter.stop();
    }
  }

  @Test
  void coldBootstrapRoutesSingleTargetWithZeroDualReportCount() {
    ClusterHealth health = new ClusterHealth(30_000L);
    ConsistentHashRing ring = new ConsistentHashRing(100);
    health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 1L, null, WorkerState.WARMING));
    health.onHeartbeat(new WorkerHeartbeatMessage(2L, "w2", 1L, null, WorkerState.WARMING));
    ConsistentHashRing.RingSnapshot snap = ring.reconcile(health);

    String key1 = findKeyOnPrimary(snap, "w1");
    String key2 = findKeyOnPrimary(snap, "w2");
    AtomicInteger publishedKeys = new AtomicInteger();
    List<String> received = new CopyOnWriteArrayList<>();
    ReportSink sink = (target, msg) -> {
      for (int i = 0; i < msg.size(); i++) {
        received.add(target + ":" + msg.keys()[i]);
        publishedKeys.incrementAndGet();
      }
      return true;
    };
    DefaultKeyReporter reporter = new DefaultKeyReporter(sink, "app", 64, 100, 1, ring, health);
    reporter.start();
    try {
      reporter.publishBatch(new TideSnapshot(new String[] { key1, key2 }, new long[] { 3L, 4L }, 2, 7L, 50L));
      Await.until(() -> publishedKeys.get() == 2, AWAIT_TIMEOUT);

      assertThat(received).containsExactlyInAnyOrder("w1:" + key1, "w2:" + key2);
      assertThat(reporter.routingStats().dualReportedKeys()).isZero();
    } finally {
      reporter.stop();
    }
  }

  @Test
  void activeShardEnqueuesAheadOfWarmingAndFullQueueDropsWarmingNonBlocking() throws Exception {
    ClusterHealth health = new ClusterHealth(30_000L);
    ConsistentHashRing ring = new ConsistentHashRing(100);
    health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 1L, null, WorkerState.ACTIVE));
    health.onHeartbeat(new WorkerHeartbeatMessage(2L, "w2", 1L, null, WorkerState.WARMING));
    ConsistentHashRing.RingSnapshot snap = ring.reconcile(health);
    String migratingKey = findKey(snap, true);

    CountDownLatch enteredSink = new CountDownLatch(1);
    CountDownLatch releaseSink = new CountDownLatch(1);
    AtomicBoolean holdFirst = new AtomicBoolean(true);
    List<String> targets = new CopyOnWriteArrayList<>();
    ReportSink blockingSink = (target, msg) -> {
      targets.add(target);
      if (holdFirst.compareAndSet(true, false)) {
        enteredSink.countDown();
        try {
          releaseSink.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return true;
    };

    // Queue capacity 1 + 1 consumer: the active batch fills the single slot while the first call blocks;
    // the warming batch must be dropped immediately without blocking the active batch.
    DefaultKeyReporter reporter = new DefaultKeyReporter(blockingSink, "app", 1, 200, 1, ring, health);
    reporter.start();
    try {
      reporter.publishBatch(new TideSnapshot(new String[] { "seed" }, new long[] { 1L }, 1, 1L, 50L));
      assertThat(enteredSink.await(5, TimeUnit.SECONDS)).isTrue();

      reporter.publishBatch(new TideSnapshot(new String[] { migratingKey }, new long[] { 9L }, 1, 9L, 50L));
      Await.until(() -> reporter.dispatcherStats().dropped() == 1L, AWAIT_TIMEOUT);
      releaseSink.countDown();

      Await.until(() -> targets.size() >= 2, AWAIT_TIMEOUT);
      assertThat(targets).containsExactly("w1", "w1");
      assertThat(reporter.routingStats().dualReportedKeys()).isEqualTo(1L);
    } finally {
      releaseSink.countDown();
      reporter.stop();
    }
  }

  private static String findKey(ConsistentHashRing.RingSnapshot snap, boolean wantWarming) {
    for (int i = 0; i < 10_000; i++) {
      String key = "dual:" + i;
      boolean hasWarming = snap.locateWarming(key) != null;
      if (hasWarming == wantWarming) {
        return key;
      }
    }
    throw new AssertionError("No key found with hasWarming=" + wantWarming);
  }

  private static String findKeyOnPrimary(ConsistentHashRing.RingSnapshot snap, String nodeId) {
    for (int i = 0; i < 10_000; i++) {
      String key = "boot:" + i;
      if (nodeId.equals(snap.locatePrimary(key))) {
        return key;
      }
    }
    throw new AssertionError("No key found for primary " + nodeId + " in " + Set.copyOf(snap.nodes()));
  }
}
