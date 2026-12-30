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
package io.github.hyshmily.zeta.worker.snapshot;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.autoconfigure.ZetaClusterProperties;
import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.worker.detection.DecisionSink;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Atomic snapshot persistence, import guards, pacing, sharding, and startup replay contracts. */
@ZetaContractTest
class SnapshotStoreAndReplayerTest {

  private static final WindowGeometry WINDOW = WindowGeometry.of(1_000L, 16);
  private static final HotKeyRule DEFAULT = new HotKeyRule(
    "defaults",
    MatchType.REGEX,
    ".*",
    Integer.MIN_VALUE,
    -1,
    10L,
    2L,
    10_000L,
    1_000L,
    null
  );

  @TempDir
  Path tempDir;

  private static final class RecordingSink implements DecisionSink {

    final List<String> hotKeys = new ArrayList<>();

    @Override
    public void submit(HE promoted) {
      hotKeys.add(promoted.key());
    }

    @Override
    public void submit(ZetaDecision decision) {}
  }

  private record Harness(
    SimpleMeterRegistry meters,
    WorkerDetectionMetrics metrics,
    SlidingWindowDetector detector,
    RuleResolver rules,
    HotKeyRegistry registry,
    RecordingSink sink,
    SnapshotStore store,
    HotspotReplayer replayer,
    ManualScheduledExecutor scheduler,
    AtomicInteger sessions,
    AtomicBoolean active
  ) implements AutoCloseable {
    @Override
    public void close() {
      replayer.cancel();
      meters.close();
    }
  }

  private Harness newHarness(
    String workerId,
    String appName,
    int maxHotKeys,
    int maxEntries,
    boolean fileEnabled,
    boolean replayOnStartup
  ) {
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(meters, appName);
    SlidingWindowDetector detector = new SlidingWindowDetector(WINDOW, 10_000L, 0);
    RuleResolver rules = new RuleResolver(RuleSet.of(List.of(), DEFAULT), maxHotKeys, metrics, WINDOW, null);
    HotKeyRegistry registry = new HotKeyRegistry(
      maxHotKeys,
      metrics,
      new AtomicLong(),
      detector::windowSumAt,
      new CoolingWheels(1)
    );
    RecordingSink sink = new RecordingSink();
    Path file = SnapshotStore.snapshotFile(tempDir, workerId, appName);
    SnapshotStore store = new SnapshotStore(
      appName,
      workerId,
      7L,
      WINDOW,
      registry,
      detector,
      metrics,
      file,
      fileEnabled,
      maxEntries
    );
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    AtomicInteger sessions = new AtomicInteger(1);
    AtomicBoolean active = new AtomicBoolean(true);
    HotspotReplayer replayer = new HotspotReplayer(
      workerId,
      appName,
      rules,
      registry,
      sink,
      metrics,
      scheduler,
      store,
      sessions::get,
      active::get,
      maxHotKeys,
      new HotspotSnapshot.Settings(
        fileEnabled,
        tempDir.toString(),
        "",
        0L,
        false,
        replayOnStartup,
        maxEntries,
        86_400_000L,
        50,
        300_000L
      )
    );
    metrics.bindReplayMeters(replayer::queued, registry::replayHoldCount);
    return new Harness(meters, metrics, detector, rules, registry, sink, store, replayer, scheduler, sessions, active);
  }

  @Test
  void derivesDefaultDirFromNormalizedEpochFileAndSanitizesFilename() {
    Path derived = SnapshotStore.defaultDir("", "relative/dir/epoch");
    assertThat(derived).isEqualTo(Path.of("relative/dir").toAbsolutePath().normalize());

    Path explicit = SnapshotStore.defaultDir(tempDir.toString(), "relative/dir/epoch");
    assertThat(explicit).isEqualTo(tempDir.toAbsolutePath().normalize());

    Path fallback = SnapshotStore.defaultDir("", "");
    assertThat(fallback).isEqualTo(Path.of(System.getProperty("java.io.tmpdir")).toAbsolutePath().normalize());

    Path file = SnapshotStore.snapshotFile(tempDir, "worker:0/a", "///");
    assertThat(file.getFileName().toString()).isEqualTo("zeta-snapshot-worker_0_a-unknown.json");
  }

  @Test
  void exportsTopKOrganicEntriesSkipsReplayHoldAndPreservesPreviousFileOnEmptyAutoExport(VirtualClock clock) {
    try (Harness h = newHarness("worker-0", "orders", 16, 2, true, false)) {
      assertThat(
        h.meters().get(WorkerDetectionMetrics.METRIC_SNAPSHOT_ENTRIES).tag("app", "orders").gauge().value()
      ).isNaN();

      long slice = h.detector().sliceIndex(clock.monoMillis());
      RuleBinding binding = Objects.requireNonNull(h.rules().binding("defaults"));
      h.detector().addCountAtSlice("k:low", 10L, slice);
      h.detector().addCountAtSlice("k:mid", 50L, slice);
      h.detector().addCountAtSlice("k:high", 100L, slice);
      h.detector().addCountAtSlice("k:hold", 999L, slice);

      assertThat(h.registry().promote("k:low", binding)).isNotNull();
      assertThat(h.registry().promote("k:mid", binding)).isNotNull();
      assertThat(h.registry().promote("k:high", binding)).isNotNull();
      assertThat(h.registry().promoteReplay("k:hold", binding, 60_000L)).isNotNull();

      HotspotSnapshot exported = h.store().exportToFile(true);
      assertThat(exported.entries()).extracting(HotspotSnapshot.Entry::key).containsExactly("k:high", "k:mid");
      assertThat(h.store().readFromFile()).isEqualTo(exported);
      assertThat(
        h.meters().get(WorkerDetectionMetrics.METRIC_SNAPSHOT_ENTRIES).tag("app", "orders").gauge().value()
      ).isEqualTo(2.0d);

      // With zero organic hot entries, auto-export skips writing and preserves the peak file.
      try (Harness empty = newHarness("worker-0", "orders", 16, 2, true, false)) {
        HotspotSnapshot skipped = empty.store().exportToFile(true);
        assertThat(skipped.entries()).isEmpty();
        assertThat(
          empty
            .meters()
            .get(WorkerDetectionMetrics.METRIC_SNAPSHOT_EXPORTS)
            .tag("app", "orders")
            .tag("outcome", "empty")
            .functionCounter()
            .count()
        ).isEqualTo(1.0d);
        assertThat(empty.store().readFromFile()).isEqualTo(exported);
      }
    }
  }

  @Test
  void rejectsCorruptOversizeWrongVersionCrossTenantAndDeduplicatesKeys() throws Exception {
    try (Harness h = newHarness("worker-0", "orders", 16, 10, true, false)) {
      assertThatThrownBy(() -> h.store().parseAndValidate("{bad".getBytes(StandardCharsets.UTF_8), 10))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid hotspot snapshot JSON");

      byte[] oversized = new byte[HotspotSnapshot.MAX_BYTES + 1];
      assertThatThrownBy(() -> h.store().parseAndValidate(oversized, 10))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exceeds");

      Files.write(h.store().filePath(), oversized);
      assertThatThrownBy(() -> h.store().readFromFile())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exceeds");

      assertThatThrownBy(() ->
        h.store().validate(new HotspotSnapshot(2, "orders", "w-0", 1L, 100L, 1_000L, List.of()), 10)
      )
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("version");

      assertThatThrownBy(() ->
        h.store().validate(new HotspotSnapshot(1, "other", "w-0", 1L, 100L, 1_000L, List.of()), 10)
      )
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("appName mismatch");

      assertThatThrownBy(() ->
        h.store().validate(new HotspotSnapshot(1, "orders", "w-0", 1L, -1L, 1_000L, List.of()), 10)
      )
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exportedAtMs");

      HotspotSnapshot deduped = h
        .store()
        .validate(
          new HotspotSnapshot(
            1,
            "orders",
            "w-0",
            1L,
            100L,
            1_000L,
            List.of(
              new HotspotSnapshot.Entry("   ", 500L, 500L, "r", 10L),
              new HotspotSnapshot.Entry("k:a", 20L, 20L, "r", 10L),
              new HotspotSnapshot.Entry("k:a", 80L, 80L, "r", 5L),
              new HotspotSnapshot.Entry("k:b", 40L, 40L, "r", 10L)
            )
          ),
          10
        );
      assertThat(deduped.entries())
        .extracting(HotspotSnapshot.Entry::key, HotspotSnapshot.Entry::windowSum)
        .containsExactly(
          org.assertj.core.groups.Tuple.tuple("k:a", 80L),
          org.assertj.core.groups.Tuple.tuple("k:b", 40L)
        );
    }
  }

  @Test
  void pacesLowRatesSmoothlyWithoutFloatingPointDrift(VirtualClock clock) {
    try (Harness h = newHarness("worker-0", "orders", 16, 16, false, false)) {
      List<HotspotSnapshot.Entry> entries = List.of(
        new HotspotSnapshot.Entry("k:1", 100L, 100L, "defaults", 10L),
        new HotspotSnapshot.Entry("k:2", 90L, 90L, "defaults", 10L),
        new HotspotSnapshot.Entry("k:3", 80L, 80L, "defaults", 10L)
      );
      HotspotSnapshot snapshot = new HotspotSnapshot(1, "orders", "worker-0", 1L, clock.wallMillis(), 1_000L, entries);

      // 3 keys/s over 100ms ticks: emits exactly 3 keys across 10 ticks with exact integer tenths.
      HotspotReplayer.StartResult start = h
        .replayer()
        .startReplay(snapshot, new HotspotReplayer.ReplayOptions(null, 3, null, 60_000L, null, null, null));
      assertThat(start.started()).isTrue();
      assertThat(h.replayer().queued()).isEqualTo(3);

      // 3 keys/s over 100ms ticks (initial tick at 0ms): 10 ticks [0..900ms] emit exactly 3 keys.
      h.scheduler().advanceMillis(200L);
      assertThat(h.sink().hotKeys).isEmpty();
      h.scheduler().advanceMillis(100L);
      assertThat(h.sink().hotKeys).containsExactly("k:1");
      h.scheduler().advanceMillis(300L);
      assertThat(h.sink().hotKeys).containsExactly("k:1", "k:2");
      h.scheduler().advanceMillis(300L);
      assertThat(h.sink().hotKeys).containsExactly("k:1", "k:2", "k:3");
      assertThat(h.replayer().isActive()).isFalse();
      assertThat(
        h.meters().get(WorkerDetectionMetrics.METRIC_REPLAY_QUEUED).tag("app", "orders").gauge().value()
      ).isZero();
      assertThat(
        h.meters().get(WorkerDetectionMetrics.METRIC_REPLAY_HOLDING).tag("app", "orders").gauge().value()
      ).isEqualTo(3.0d);
    }
  }

  @Test
  void filtersByClusterNodesUsingFiveHundredVirtualNodesAndAppliesPatternAndGuards(VirtualClock clock) {
    try (Harness h = newHarness("worker-0", "orders", 16, 16, false, false)) {
      List<String> nodes = List.of("worker-0", "worker-1", "worker-2");
      ConsistentHashRing ring = new ConsistentHashRing(ZetaClusterProperties.RING_VIRTUAL_NODES);
      ring.rebuild(Set.copyOf(nodes));

      List<HotspotSnapshot.Entry> entries = new ArrayList<>();
      List<String> expectedOwned = new ArrayList<>();
      for (int i = 0; i < 60; i++) {
        String key = i % 2 == 0 ? "order:" + i : "cart:" + i;
        entries.add(new HotspotSnapshot.Entry(key, 1_000L - i, 1_000L - i, "defaults", 10L));
        if (key.startsWith("order:") && "worker-0".equals(ring.locateNode(key))) {
          expectedOwned.add(key);
        }
      }
      HotspotSnapshot merged = new HotspotSnapshot(1, "orders", "cron", 1L, clock.wallMillis(), 1_000L, entries);

      // Stale snapshot refused.
      HotspotSnapshot stale = new HotspotSnapshot(
        1,
        "orders",
        "cron",
        1L,
        clock.wallMillis() - 10_000L,
        1_000L,
        entries
      );
      assertThatThrownBy(() ->
        h.replayer().startReplay(stale, new HotspotReplayer.ReplayOptions(null, 50, 1_000L, 60_000L, null, null, null))
      ).isInstanceOf(IllegalStateException.class);
      assertThat(
        h
          .meters()
          .get(WorkerDetectionMetrics.METRIC_REPLAY_SKIPPED)
          .tag("app", "orders")
          .tag("reason", "stale")
          .functionCounter()
          .count()
      ).isEqualTo(60.0d);

      // Future NTP skew (> 60s) is accepted.
      HotspotSnapshot future = new HotspotSnapshot(
        1,
        "orders",
        "cron",
        1L,
        clock.wallMillis() + 120_000L,
        1_000L,
        entries
      );
      h.sessions().set(0);
      assertThatThrownBy(() -> h.replayer().startReplay(future, HotspotReplayer.ReplayOptions.DEFAULTS))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("No active App sessions");

      h.sessions().set(1);
      h.active().set(false);
      assertThatThrownBy(() -> h.replayer().startReplay(future, HotspotReplayer.ReplayOptions.DEFAULTS))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("not active");

      h.active().set(true);
      HotspotReplayer.StartResult start = h
        .replayer()
        .startReplay(merged, new HotspotReplayer.ReplayOptions("order:*", 500, 60_000L, 60_000L, 16, nodes, null));
      assertThat(start.queued()).isEqualTo(Math.min(expectedOwned.size(), 16));
      assertThatThrownBy(() -> h.replayer().startReplay(merged, HotspotReplayer.ReplayOptions.DEFAULTS))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("already active");

      h.scheduler().advanceMillis(200L);
      assertThat(h.sink().hotKeys).isEqualTo(expectedOwned.subList(0, Math.min(expectedOwned.size(), 16)));
    }
  }

  @Test
  void startupReplayTriggersOnceWhenActiveAndSessionsPresent(VirtualClock clock) {
    try (Harness h = newHarness("worker-0", "orders", 8, 8, true, true)) {
      HotspotSnapshot snap = new HotspotSnapshot(
        1,
        "orders",
        "worker-0",
        1L,
        clock.wallMillis(),
        1_000L,
        List.of(new HotspotSnapshot.Entry("p:1", 100L, 100L, "defaults", 10L))
      );
      h.store().saveImported(snap);

      h.active().set(false);
      assertThat(h.replayer().triggerStartupReplayIfReady()).isFalse();

      h.active().set(true);
      h.sessions().set(0);
      assertThat(h.replayer().triggerStartupReplayIfReady()).isFalse();

      h.sessions().set(1);
      assertThat(h.replayer().triggerStartupReplayIfReady()).isTrue();
      assertThat(h.replayer().triggerStartupReplayIfReady()).isFalse();

      h.scheduler().advanceMillis(100L);
      assertThat(h.sink().hotKeys).containsExactly("p:1");
    }
  }

  @Test
  void stopsActiveReplayWhenSessionsDropOrWorkerBecomesInactive(VirtualClock clock) {
    try (Harness h = newHarness("worker-0", "orders", 8, 8, false, false)) {
      HotspotSnapshot snap = new HotspotSnapshot(
        1,
        "orders",
        "worker-0",
        1L,
        clock.wallMillis(),
        1_000L,
        List.of(
          new HotspotSnapshot.Entry("p:1", 100L, 100L, "defaults", 10L),
          new HotspotSnapshot.Entry("p:2", 90L, 90L, "defaults", 10L)
        )
      );
      h.replayer().startReplay(snap, new HotspotReplayer.ReplayOptions(null, 5, null, 60_000L, null, null, null));
      h.sessions().set(0);
      h.scheduler().advanceMillis(200L);

      assertThat(h.replayer().isActive()).isFalse();
      assertThat(h.replayer().status().reason()).isEqualTo("no_sessions");
      assertThat(h.sink().hotKeys).isEmpty();
    }
  }

  @Test
  void staggeredStartupReplaysMatchingKeysNowAndPendingKeysWhenSubscribersArrive(VirtualClock clock) {
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    try {
      WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(meters, "orders");
      SlidingWindowDetector detector = new SlidingWindowDetector(WINDOW, 10_000L, 0);
      RuleResolver rules = new RuleResolver(RuleSet.of(List.of(), DEFAULT), 16, metrics, WINDOW, null);
      HotKeyRegistry registry = new HotKeyRegistry(
        16,
        metrics,
        new AtomicLong(),
        detector::windowSumAt,
        new CoolingWheels(1)
      );
      RecordingSink sink = new RecordingSink();
      Path file = SnapshotStore.snapshotFile(tempDir, "worker-stagger", "orders");
      SnapshotStore store = new SnapshotStore(
        "orders",
        "worker-stagger",
        7L,
        WINDOW,
        registry,
        detector,
        metrics,
        file,
        true,
        16
      );
      ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
      Set<String> activePrefixes = new java.util.HashSet<>(Set.of("orders:"));
      HotspotReplayer replayer = new HotspotReplayer(
        "worker-stagger",
        "orders",
        rules,
        registry,
        sink,
        metrics,
        scheduler,
        store,
        () -> 1,
        key -> activePrefixes.stream().anyMatch(key::startsWith),
        () -> true,
        16,
        new HotspotSnapshot.Settings(true, tempDir.toString(), "", 0L, false, true, 16, 60_000L, 50, 60_000L)
      );
      store.saveImported(
        new HotspotSnapshot(
          1,
          "orders",
          "worker-stagger",
          1L,
          clock.wallMillis(),
          1_000L,
          List.of(
            new HotspotSnapshot.Entry("orders:1", 100L, 100L, "defaults", 10L),
            new HotspotSnapshot.Entry("users:2", 90L, 90L, "defaults", 10L)
          )
        )
      );

      assertThat(replayer.triggerStartupReplayIfReady()).isTrue();
      scheduler.advanceMillis(100L);
      assertThat(sink.hotKeys).containsExactly("orders:1");

      // Manual replay skips unsubscribed keys and records UNSUBSCRIBED without promoting.
      HotspotReplayer.StartResult manual = replayer.startReplay(
        new HotspotSnapshot(
          1,
          "orders",
          "worker-stagger",
          1L,
          clock.wallMillis(),
          1_000L,
          List.of(new HotspotSnapshot.Entry("billing:3", 80L, 80L, "defaults", 10L))
        ),
        HotspotReplayer.ReplayOptions.DEFAULTS
      );
      assertThat(manual.started()).isFalse();
      assertThat(manual.unsubscribed()).isEqualTo(1);
      assertThat(
        meters
          .get(WorkerDetectionMetrics.METRIC_REPLAY_SKIPPED)
          .tag("reason", WorkerDetectionMetrics.ReplaySkipReason.UNSUBSCRIBED.tag())
          .functionCounter()
          .count()
      ).isEqualTo(1.0d);

      // Once users: connects, pending startup key replays immediately.
      activePrefixes.add("users:");
      assertThat(replayer.triggerStartupReplayIfReady()).isTrue();
      scheduler.advanceMillis(100L);
      assertThat(sink.hotKeys).containsExactly("orders:1", "users:2");
      replayer.cancel();
    } finally {
      meters.close();
    }
  }
}
