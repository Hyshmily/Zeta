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
package io.github.hyshmily.zeta.it.sim;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.sync.worker.HotSnapshot;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.junit.ZetaMatrix;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import io.github.hyshmily.zeta.util.clock.StampClock;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import io.github.hyshmily.zeta.worker.dispatch.WorkerBroadcaster;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * DST protocol and clock scenarios: poison-frame survival, multi-worker {@link RuleSet} hash drift,
 * multi-chunk {@code HOT_SNAPSHOT} reconciliation/reordering, and clock-skew staleness boundaries.
 */
@ZetaContractTest
@ZetaMatrix
class ProtocolAndClockSimTest {

  @Test
  void survivesPoisonTruncatedAndOversizedFramesWithoutDisruptingValidTraffic(VirtualClock clock) {
    try (ZetaFixture fixture = ZetaFixture.builder().clock(clock).build()) {
      fixture.clusterHealth().onHeartbeat(new WorkerHeartbeatMessage(1L, "w0", 1L));
      fixture.zeta().put("sync:victim", "alive");

      byte[] validDecision = WireCodec.encodeDecision("hot:ok", DecisionKind.HOT, 5L, 1L, 1L, "w0").bytes();
      WireFrame truncatedDecision = new WireFrame(Arrays.copyOf(validDecision, validDecision.length - 2));
      WireFrame badVersionDecision = WireCodec.encodeDecision("hot:bad", DecisionKind.HOT, 0L, 1L, 1L, "w0");
      WireFrame badEpochDecision = WireCodec.encodeDecision("hot:neg", DecisionKind.HOT, 1L, -1L, 1L, "w0");

      assertThatThrownBy(() -> WireCodec.decodeDecision(truncatedDecision)).isInstanceOf(
        IllegalArgumentException.class
      );
      assertThatThrownBy(() -> WireCodec.decodeDecision(badVersionDecision)).isInstanceOf(
        IllegalArgumentException.class
      );
      assertThatThrownBy(() -> WireCodec.decodeDecision(badEpochDecision)).isInstanceOf(IllegalArgumentException.class);

      byte[] validSync = WireCodec.encodeSync("peer", 9L, SyncType.INVALIDATE, 1L, 50L, "k").bytes();
      WireFrame truncatedSync = new WireFrame(Arrays.copyOf(validSync, validSync.length - 1));
      WireFrame trailingSync = new WireFrame(Arrays.copyOf(validSync, validSync.length + 1));
      assertThatThrownBy(() -> WireCodec.decodeSync(truncatedSync, "self")).isInstanceOf(
        IllegalArgumentException.class
      );
      assertThatThrownBy(() -> WireCodec.decodeSync(trailingSync, "self")).isInstanceOf(IllegalArgumentException.class);

      fixture.workerListener().onFrame(badVersionDecision);
      fixture.workerListener().onFrame(WireCodec.encodeDecision("hot:ok", DecisionKind.HOT, 5L, 1L, 2L, "w0"));
      fixture.syncListener().onFrame(trailingSync);
      fixture
        .syncListener()
        .onFrame(
          WireCodec.encodeSync(
            "peer",
            9L,
            SyncType.INVALIDATE,
            2L,
            fixture.stampClock().nextStamp() + 10L,
            "sync:victim"
          )
        );
      fixture.drainTasks();

      assertThat(fixture.heatView().isClusterHot("hot:ok")).isTrue();
      assertThat((Object) fixture.zeta().peek("sync:victim")).isNull();
    }
  }

  @Test
  void detectsRuleSetHashDivergenceAndIgnoresDeclarationOrder() {
    HotKeyRule fallback = new HotKeyRule("default", MatchType.REGEX, ".*", 0, 0, 10L, 2L, 1_000L, 200L, null);
    HotKeyRule ruleA = new HotKeyRule("users", MatchType.PREFIX, "users:", 10, 0, 20L, 5L, 2_000L, 500L, null);
    HotKeyRule ruleB = new HotKeyRule("orders", MatchType.PREFIX, "orders:", 5, 1, 30L, 0L, 0L, 1_000L, null);
    HotKeyRule drifted = new HotKeyRule("orders", MatchType.PREFIX, "orders:", 5, 1, 31L, 0L, 0L, 1_000L, null);

    RuleSet worker1 = RuleSet.of(List.of(ruleA, ruleB), fallback);
    RuleSet worker2 = RuleSet.of(List.of(ruleB, ruleA), fallback);
    RuleSet worker3 = RuleSet.of(List.of(ruleA, drifted), fallback);

    assertThat(worker1.hash()).hasSize(16).isEqualTo(worker2.hash());
    assertThat(worker3.hash()).isNotEqualTo(worker1.hash());
  }

  @Test
  void reconcilesOrderedMultiChunkSnapshotAndSkipsReconcileWhenReordered(VirtualClock clock) {
    try (ZetaFixture fixture = ZetaFixture.builder().clock(clock).build()) {
      fixture.clusterHealth().onHeartbeat(new WorkerHeartbeatMessage(1L, "w0", 1L));
      fixture
        .workerListener()
        .onFrame(WireCodec.encodeDecision("stale:below-fence", DecisionKind.HOT, 10L, 1L, 1L, "w0"));
      fixture
        .workerListener()
        .onFrame(WireCodec.encodeDecision("live:above-fence", DecisionKind.HOT, 500L, 1L, 2L, "w0"));
      fixture.drainTasks();
      assertThat(fixture.heatView().isClusterHot("stale:below-fence")).isTrue();
      assertThat(fixture.heatView().isClusterHot("live:above-fence")).isTrue();

      List<HotSnapshot.Entry> all = new ArrayList<>(120);
      for (int i = 0; i < 120; i++) {
        all.add(new HotSnapshot.Entry("snap:" + i, 50L + i));
      }
      List<WireFrame> orderedChunks = List.of(
        WireCodec.encodeHotSnapshot(new HotSnapshot(100L, "w0", 1L, 200L, 0, false, all.subList(0, 40))),
        WireCodec.encodeHotSnapshot(new HotSnapshot(100L, "w0", 1L, 200L, 1, false, all.subList(40, 80))),
        WireCodec.encodeHotSnapshot(new HotSnapshot(100L, "w0", 1L, 200L, 2, true, all.subList(80, 120)))
      );
      for (WireFrame chunk : orderedChunks) {
        fixture.workerListener().onSnapshot(chunk);
      }
      fixture.drainTasks();

      assertThat(fixture.heatView().isClusterHot("snap:0")).isTrue();
      assertThat(fixture.heatView().isClusterHot("snap:119")).isTrue();
      assertThat(fixture.heatView().isClusterHot("live:above-fence")).isTrue();
      assertThat(fixture.heatView().isClusterHot("stale:below-fence")).isFalse();

      fixture
        .workerListener()
        .onFrame(WireCodec.encodeDecision("keep:on-broken", DecisionKind.HOT, 180L, 1L, 3L, "w0"));
      fixture.drainTasks();
      List<WireFrame> shuffled = new ArrayList<>(
        List.of(
          WireCodec.encodeHotSnapshot(
            new HotSnapshot(101L, "w0", 1L, 300L, 0, false, List.of(new HotSnapshot.Entry("reord:0", 250L)))
          ),
          WireCodec.encodeHotSnapshot(
            new HotSnapshot(101L, "w0", 1L, 300L, 1, false, List.of(new HotSnapshot.Entry("reord:1", 251L)))
          ),
          WireCodec.encodeHotSnapshot(
            new HotSnapshot(101L, "w0", 1L, 300L, 2, true, List.of(new HotSnapshot.Entry("reord:2", 252L)))
          )
        )
      );
      // Force out-of-order arrival so snapshot assembly detects broken sequence and skips revocation.
      Collections.swap(shuffled, 1, 2);
      for (WireFrame chunk : shuffled) {
        fixture.workerListener().onSnapshot(chunk);
      }
      fixture.drainTasks();

      assertThat(fixture.heatView().isClusterHot("reord:0")).isTrue();
      assertThat(fixture.heatView().isClusterHot("reord:2")).isTrue();
      assertThat(fixture.heatView().isClusterHot("keep:on-broken")).isTrue();
    }
  }

  @Test
  void enforcesReportStalenessDropBoundaryAndStampClockAntiDriftCeiling(VirtualClock clock) {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(registry);
    HotKeyRule rule = new HotKeyRule("default", MatchType.REGEX, ".*", 0, 0, 10L, 1L, 500L, 100L, null);
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(1_000L, 16), 1_000L, 0);
    HotKeyRegistry hotRegistry = new HotKeyRegistry(
      100,
      metrics,
      new AtomicLong(),
      detector::windowSumAt,
      new CoolingWheels(1)
    );
    WorkerBroadcaster broadcaster = new WorkerBroadcaster(
      frame -> 1,
      new WorkerIdentity("w0", 1L),
      metrics,
      10_000L,
      1_024L
    );
    DecisionDispatcher dispatcher = new DecisionDispatcher(
      64,
      64,
      1_000,
      1_000,
      64,
      64,
      10_000L,
      broadcaster,
      metrics,
      hotRegistry::abort,
      hotRegistry::isCurrent
    );
    DetectionPipeline pipeline = new DetectionPipeline(
      detector,
      new RuleResolver(RuleSet.of(List.of(), rule), 100, metrics),
      hotRegistry,
      dispatcher,
      60_000L,
      true
    );
    ReportConsumer consumer = new ReportConsumer(pipeline, 1L, metrics);
    dispatcher.start();
    try {
      long now = clock.wallMillis();
      consumer.onFrame(report("old-wall", now - 5_000L, 10L));
      assertThat(hotRegistry.isHot("old-wall")).isTrue();

      consumer.onFrame(report("future-clock", now + 30_000L, 10L));
      assertThat(hotRegistry.isHot("future-clock")).isTrue();

      MonotonicStampClock stampClock = new MonotonicStampClock(1L, 60_000L);
      long localStamp = stampClock.nextStamp();
      long slightlyAhead =
        ((now - StampClock.EPOCH + 5_000L) << StampClock.TIMESTAMP_SHIFT) | (2L << StampClock.SEQUENCE_BITS_FOR_RANGE);
      long wildlyAhead =
        ((now - StampClock.EPOCH + 120_000L) << StampClock.TIMESTAMP_SHIFT) |
        (2L << StampClock.SEQUENCE_BITS_FOR_RANGE);

      assertThat(stampClock.observe(slightlyAhead)).isTrue();
      assertThat(stampClock.nextStamp()).isGreaterThan(slightlyAhead).isGreaterThan(localStamp);
      assertThat(stampClock.observe(wildlyAhead)).isFalse();
      assertThat(stampClock.nextStamp()).isLessThan(wildlyAhead);
      assertThat(stampClock.skewMillis()).isGreaterThan(0L);
    } finally {
      dispatcher.stop();
      registry.close();
    }
  }

  private static WireFrame report(String key, long timestampMs, long count) {
    return WireCodec.encodeReport(
      new ReportMessage(1L, timestampMs, 1L, new String[] { key }, new long[] { count }, 1)
    );
  }
}
