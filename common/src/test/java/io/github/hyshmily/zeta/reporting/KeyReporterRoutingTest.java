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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.AccessCounter;
import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.ReportSink;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Multi-target routing tests for {@link DefaultKeyReporter}: one flush fans out to one batch per
 * alive Worker target, and every enqueued batch is published.
 */
@ZetaContractTest
class KeyReporterRoutingTest {

  private static final int QUEUE_CAPACITY = 1000;

  private ScheduledExecutorService scheduler;
  private TestReportPublisher testPublisher;
  private ConsistentHashRing ring;
  private HealthView healthView;
  private DefaultKeyReporter reporter;
  private AccessCounter reporterCounter;

  static class TestReportPublisher implements ReportSink {

    final List<String> targets = new CopyOnWriteArrayList<>();
    final List<ReportMessage> messages = new CopyOnWriteArrayList<>();
    volatile int publishCount = 0;

    @Override
    public boolean publish(String target, ReportMessage message) {
      targets.add(target);
      messages.add(message);
      publishCount++;
      return true;
    }
  }

  @BeforeEach
  void setUp() {
    scheduler = Executors.newSingleThreadScheduledExecutor();
    testPublisher = new TestReportPublisher();
    ring = new ConsistentHashRing(150);
    healthView = new ClusterHealth(30000);
    reporter = new DefaultKeyReporter(testPublisher, "testApp", QUEUE_CAPACITY, 100, 1, ring, healthView);
    reporterCounter = new AccessCounter(
      mock(io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector.class),
      reporter,
      scheduler,
      50L,
      AccessCounter.DEFAULT_DETECTOR_INTERVAL_MS
    );
    reporterCounter.afterPropertiesSet();
  }

  @AfterEach
  void tearDown() {
    reporter.stop();
    scheduler.shutdownNow();
  }

  private static void record(AccessCounter counter, String key) {
    counter.record(key, 1L, Zeta.TagMode.RECORD);
  }

  private static void registerWorker(HealthView hv, String workerId) {
    hv.onHeartbeat(new WorkerHeartbeatMessage(0L, workerId, 1L, null));
  }

  private void awaitPublish(int minCount) {
    Await.until(() -> testPublisher.publishCount >= minCount, Duration.ofSeconds(8));
  }

  @Test
  void zeroOfferTimeout_publishesInsteadOfDropping() throws Exception {
    DefaultKeyReporter zeroTimeout = new DefaultKeyReporter(
      testPublisher,
      "testApp",
      QUEUE_CAPACITY,
      0,
      1,
      ring,
      healthView
    );
    zeroTimeout.start();
    try {
      registerWorker(healthView, "worker-1");
      zeroTimeout.publishDirect(Map.of("zero-timeout-key", 1L));

      awaitPublish(1);

      assertThat(testPublisher.publishCount)
        .as("a zero offer timeout means non-blocking, not an exhausted budget")
        .isGreaterThanOrEqualTo(1);
    } finally {
      zeroTimeout.stop();
    }
  }

  @Test
  void aSingleAdmittedTargetRoutesWithoutConsultingTheRing() throws Exception {
    ClusterHealth snapshotHealth = new ClusterHealth(30_000);
    registerWorker(snapshotHealth, "worker-1");
    ConsistentHashRing real = new ConsistentHashRing(1);
    ConsistentHashRing.RingSnapshot snapshot = real.reconcile(snapshotHealth);
    ConsistentHashRing failingRing = mock(ConsistentHashRing.class);
    when(failingRing.reconcile(any())).thenReturn(snapshot);
    when(failingRing.locateNode(anyString())).thenThrow(new AssertionError("single target must not hash"));
    DefaultKeyReporter single = new DefaultKeyReporter(
      testPublisher,
      "testApp",
      QUEUE_CAPACITY,
      0,
      1,
      failingRing,
      healthView
    );
    single.start();
    try {
      registerWorker(healthView, "worker-1");
      single.publishDirect(Map.of("only-key", 3L));

      awaitPublish(1);
      assertThat(testPublisher.targets).containsExactly("worker-1");
    } finally {
      single.stop();
    }
  }

  @Test
  void flush_fansOutOneBatchPerTarget() throws Exception {
    registerWorker(healthView, "worker-1");
    registerWorker(healthView, "worker-2");
    reporter.start();

    // Deterministically pin one key per Worker so a single flush fans out to
    // two batches.
    Set<String> alive = ring.rebuildIfPossible(healthView);
    assertThat(alive).containsExactlyInAnyOrder("worker-1", "worker-2");
    Map<String, String> keyPerTarget = new HashMap<>();
    for (int i = 0; i < 10_000 && keyPerTarget.size() < 2; i++) {
      String key = "pin-" + i;
      String target = ring.locateNode(key, alive::contains);
      keyPerTarget.putIfAbsent(target, key);
    }
    assertThat(keyPerTarget).as("one key pinned per worker").hasSize(2);
    List<String> pinned = new ArrayList<>(keyPerTarget.values());
    record(reporterCounter, pinned.get(0));
    record(reporterCounter, pinned.get(1));

    awaitPublish(2);

    assertThat(new HashSet<>(testPublisher.targets))
      .as("both worker targets received a batch")
      .containsExactlyInAnyOrder("worker-1", "worker-2");
  }

  @Test
  void publishBatch_singleTargetFastPathForwardsValidEntriesAndFiltersInvalid() {
    registerWorker(healthView, "worker-1");
    reporter.start();

    String[] keys = { "k1", "k2" };
    long[] counts = { 3L, 5L };
    reporter.publishBatch(new io.github.hyshmily.zeta.counter.TideSnapshot(keys, counts, 2, 8L, 50L));
    awaitPublish(1);

    ReportMessage clean = testPublisher.messages.get(0);
    assertThat(clean.size()).isEqualTo(2);
    assertThat(clean.keys()).isSameAs(keys);
    assertThat(clean.counts()).isSameAs(counts);

    reporter.publishBatch(
      new io.github.hyshmily.zeta.counter.TideSnapshot(
        new String[] { "keep", null, "drop-zero", "keep2" },
        new long[] { 2L, 4L, 0L, 7L },
        4,
        9L,
        50L
      )
    );
    awaitPublish(2);

    ReportMessage filtered = testPublisher.messages.get(1);
    assertThat(filtered.size()).isEqualTo(2);
    assertThat(filtered.keys()[0]).isEqualTo("keep");
    assertThat(filtered.counts()[0]).isEqualTo(2L);
    assertThat(filtered.keys()[1]).isEqualTo("keep2");
    assertThat(filtered.counts()[1]).isEqualTo(7L);
  }
}
