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
package io.github.hyshmily.zeta.worker.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.worker.detection.DecisionSink;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleMode;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.rule.ShadowTracker;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.endpoint.ZetaWorkerEndpoint;
import io.github.hyshmily.zeta.worker.lifecycle.WorkerLifecycle;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.github.hyshmily.zeta.worker.snapshot.HotspotReplayer;
import io.github.hyshmily.zeta.worker.snapshot.HotspotSnapshot;
import io.github.hyshmily.zeta.worker.snapshot.SnapshotAdmin;
import io.github.hyshmily.zeta.worker.snapshot.SnapshotSettings;
import io.github.hyshmily.zeta.worker.snapshot.SnapshotStore;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.context.ApplicationEventPublisher;

/** Shutdown export ordering, drain-delay subtraction, and {@code /actuator/zeta/snapshot} contracts. */
@ZetaContractTest
class WorkerSnapshotAdminAndShutdownTest {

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

  @Test
  void shutdownRunsExportAfterDrainingAndSubtractsExportElapsedTime(VirtualClock clock) {
    List<String> events = new ArrayList<>();
    ApplicationEventPublisher publisher = event -> {
      if (event instanceof AvailabilityChangeEvent<?> change) {
        events.add("state:" + change.getState());
      }
    };

    WorkerGracefulShutdown shutdown = new WorkerGracefulShutdown(
      publisher,
      3_000L,
      () -> events.add("draining"),
      () -> {
        events.add("export");
        clock.advanceMono(Duration.ofMillis(1_200));
      },
      ms -> events.add("pause:" + ms)
    );
    shutdown.start();
    shutdown.stop();

    assertThat(events).containsExactly("state:" + ReadinessState.REFUSING_TRAFFIC, "draining", "export", "pause:1800");

    // When export exceeds drainDelayMs, pause is skipped.
    events.clear();
    WorkerGracefulShutdown slow = new WorkerGracefulShutdown(
      publisher,
      1_000L,
      () -> events.add("draining"),
      () -> {
        events.add("export");
        clock.advanceMono(Duration.ofMillis(1_500));
      },
      ms -> events.add("pause:" + ms)
    );
    slow.start();
    slow.stop();
    assertThat(events).containsExactly("state:" + ReadinessState.REFUSING_TRAFFIC, "draining", "export");

    // A failing export hook still pauses for the remaining drain delay.
    events.clear();
    WorkerGracefulShutdown failing = new WorkerGracefulShutdown(
      publisher,
      1_000L,
      () -> events.add("draining"),
      () -> {
        events.add("export-fail");
        throw new IllegalStateException("disk full");
      },
      ms -> events.add("pause:" + ms)
    );
    failing.start();
    failing.stop();
    assertThat(events).containsExactly(
      "state:" + ReadinessState.REFUSING_TRAFFIC,
      "draining",
      "export-fail",
      "pause:1000"
    );
  }

  @Test
  @SuppressWarnings("unchecked")
  void endpointExposesReplayHoldStatusAndAuthenticatedSnapshotOperations(VirtualClock clock) throws Exception {
    WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(null, "orders");
    SlidingWindowDetector detector = new SlidingWindowDetector(WINDOW, 100L, 0);
    RuleResolver rules = new RuleResolver(RuleSet.of(List.of(), DEFAULT), 16, metrics, WINDOW, null);
    HotKeyRegistry registry = new HotKeyRegistry(
      16,
      metrics,
      new AtomicLong(),
      detector::windowSumAt,
      new CoolingWheels(1)
    );
    DecisionSink sink = new DecisionSink() {
      @Override
      public void submit(HE promoted) {}

      @Override
      public void submit(ZetaDecision decision) {}
    };
    Path file = SnapshotStore.snapshotFile(tempDir, "worker-0", "orders");
    SnapshotStore store = new SnapshotStore(
      "orders",
      "worker-0",
      3L,
      WINDOW,
      registry,
      detector,
      metrics,
      file,
      true,
      10
    );
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    AtomicInteger sessions = new AtomicInteger(1);
    SnapshotSettings snapSettings = new SnapshotSettings(
      true,
      tempDir.toString(),
      "",
      300_000L,
      true,
      false,
      10,
      86_400_000L,
      50,
      60_000L
    );
    HotspotReplayer replayer = new HotspotReplayer(
      "worker-0",
      "orders",
      rules,
      registry,
      sink,
      metrics,
      scheduler,
      store,
      sessions::get,
      () -> true,
      16,
      snapSettings
    );
    SnapshotAdmin admin = new SnapshotAdmin("orders", store, replayer, registry, snapSettings);
    ZetaWorkerEndpoint endpoint = new ZetaWorkerEndpoint(
      Map.of(
        "orders",
        new ZetaWorkerEndpoint.TenantView(
          "orders",
          rules,
          WINDOW,
          registry,
          new CoolingWheels(1),
          detector,
          new SessionRegistry(),
          null,
          null,
          "secret"::equals,
          null,
          null,
          null,
          admin
        )
      ),
      KeyRedactor.of(false),
      new WorkerIdentity("worker-0", 3L)
    );

    RuleBinding binding = Objects.requireNonNull(rules.binding("defaults"));
    detector.addCountAtSlice("secret:key", 50L, detector.sliceIndex(clock.monoMillis()));
    assertThat(registry.promote("secret:key", binding)).isNotNull();
    assertThat(endpoint.info(null, "secret:key", null)).containsEntry("replayHold", false);

    // Unauthorized write rejected.
    assertThatThrownBy(() -> endpoint.operate("snapshot", null, "wrong", "export", null, null, null, null))
      .isInstanceOf(InvalidEndpointRequestException.class)
      .hasMessageContaining("unauthorized");
    assertThatThrownBy(() -> endpoint.readSection("unknown", null, null, null))
      .isInstanceOf(InvalidEndpointRequestException.class)
      .hasMessageContaining("unknown section");

    // Export persists to file; GET /actuator/zeta/snapshot never emits raw business keys.
    ObjectMapper mapper = new ObjectMapper();
    Map<String, Object> exported = endpoint.operate("snapshot", null, "secret", "export", null, null, true, null);
    assertThat(exported).containsEntry("persisted", true).containsEntry("entryCount", 1);
    HotspotSnapshot portable = (HotspotSnapshot) exported.get("snapshot");
    assertThat(portable.entries()).extracting(HotspotSnapshot.Entry::key).containsExactly("secret:key");

    Map<String, Object> status = endpoint.readSection("snapshot", null, null, null);
    assertThat(status.toString()).doesNotContain("secret:key");
    assertThat(status).containsEntry("enabled", true).containsEntry("fileExists", true);

    // Import + inline replay promotes replay-held entry and exposes replayHold=true.
    HotspotSnapshot inline = new HotspotSnapshot(
      1,
      "orders",
      "worker-0",
      3L,
      clock.wallMillis(),
      1_000L,
      List.of(new HotspotSnapshot.Entry("secret:replayed", 100L, 100L, "defaults", 10L))
    );
    String importPayload = mapper.writeValueAsString(Map.of("snapshot", inline, "replay", true, "keysPerSecond", 5));
    Map<String, Object> imported = endpoint.operate(
      "snapshot",
      null,
      "secret",
      "import",
      null,
      null,
      null,
      importPayload
    );
    assertThat(imported).containsEntry("persisted", true).containsEntry("replayed", true);
    assertThat((Map<String, Object>) imported.get("replay")).containsEntry("started", true);

    Map<String, Object> cancelled = endpoint.operate("snapshot", null, "secret", "cancel", null, null, null, null);
    assertThat(cancelled).containsEntry("cancelled", true);

    // Replay from file promotes queued entry into REPLAY_HOLD.
    Map<String, Object> replayed = endpoint.operate(
      "snapshot",
      null,
      "secret",
      "replay",
      null,
      null,
      null,
      "{\"keysPerSecond\":50}"
    );
    assertThat(replayed).containsEntry("started", true).containsEntry("queued", 1);
    scheduler.advanceMillis(100L);
    assertThat(endpoint.info(null, "secret:replayed", null))
      .containsEntry("replayHold", true)
      .containsEntry("hot", true);
  }

  @Test
  void warmingBlocksReplayUntilActivatedAlongsideShadowTracker(VirtualClock clock) {
    WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(null, "orders");
    SlidingWindowDetector detector = new SlidingWindowDetector(WINDOW, 100L, 0);
    ShadowTracker shadow = new ShadowTracker(16);
    HotKeyRule shadowRule = new HotKeyRule(
      "shadow-cand",
      MatchType.PREFIX,
      "sh:",
      0,
      0,
      5L,
      1L,
      10_000L,
      1_000L,
      null,
      0.0d,
      0.0d,
      RuleMode.SHADOW
    );
    RuleResolver rules = new RuleResolver(
      RuleSet.of(List.of(shadowRule), DEFAULT),
      16,
      metrics,
      WINDOW,
      null,
      0L,
      shadow
    );
    HotKeyRegistry registry = new HotKeyRegistry(
      16,
      metrics,
      new AtomicLong(),
      detector::windowSumAt,
      new CoolingWheels(1)
    );
    List<String> promotedKeys = new ArrayList<>();
    DecisionSink sink = new DecisionSink() {
      @Override
      public void submit(HE promoted) {
        promotedKeys.add(promoted.key());
      }

      @Override
      public void submit(ZetaDecision decision) {}
    };
    Path file = SnapshotStore.snapshotFile(tempDir, "worker-0", "orders");
    SnapshotStore store = new SnapshotStore(
      "orders",
      "worker-0",
      3L,
      WINDOW,
      registry,
      detector,
      metrics,
      file,
      true,
      10
    );
    HotspotSnapshot snapshot = new HotspotSnapshot(
      1,
      "orders",
      "worker-0",
      3L,
      clock.wallMillis(),
      1_000L,
      List.of(new HotspotSnapshot.Entry("warm:replayed", 100L, 100L, "defaults", 10L))
    );
    assertThat(store.saveImported(snapshot)).isTrue();

    ManualScheduledExecutor controlScheduler = new ManualScheduledExecutor();
    ManualScheduledExecutor sweepScheduler = new ManualScheduledExecutor();
    WorkerLifecycle lifecycle = new WorkerLifecycle(
      "orders",
      500L,
      controlScheduler,
      sweepScheduler,
      ignored -> {},
      ignored -> {}
    );
    SnapshotSettings snapSettings = new SnapshotSettings(
      true,
      tempDir.toString(),
      "",
      0L,
      false,
      true,
      10,
      86_400_000L,
      50,
      60_000L
    );
    HotspotReplayer replayer = new HotspotReplayer(
      "worker-0",
      "orders",
      rules,
      registry,
      sink,
      metrics,
      sweepScheduler,
      store,
      () -> 1,
      lifecycle::isPromoteEnabled,
      16,
      snapSettings
    );
    lifecycle.onActivated(replayer::triggerStartupReplayIfReady);

    // While WARMING, startup and manual replay are blocked while shadow tracking stays active.
    lifecycle.armWarmup();
    assertThat(lifecycle.isPromoteEnabled()).isFalse();
    assertThat(replayer.triggerStartupReplayIfReady()).isFalse();
    assertThatThrownBy(() -> replayer.startReplay(snapshot, HotspotReplayer.ReplayOptions.DEFAULTS))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("not active");
    assertThat(shadow.promote("sh:k1", Objects.requireNonNull(rules.binding("shadow-cand")), rules.current())).isTrue();

    // Transitioning WARMING -> ACTIVE fires onActivated -> startup replay without disturbing ShadowTracker.
    controlScheduler.advanceMillis(500L);
    sweepScheduler.advanceMillis(100L);
    assertThat(lifecycle.isPromoteEnabled()).isTrue();
    assertThat(promotedKeys).containsExactly("warm:replayed");
    assertThat(registry.entry("warm:replayed")).isNotNull().matches(HE::isReplayHold);
    assertThat(shadow.hotRuleId("sh:k1")).isEqualTo("shadow-cand");
    assertThat(registry.isHot("sh:k1")).isFalse();
  }
}
