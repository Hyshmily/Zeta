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
package io.github.hyshmily.zeta.it.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.heat.CoolContext;
import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.heat.HeatPolicy;
import io.github.hyshmily.zeta.it.testkit.E2EApp;
import io.github.hyshmily.zeta.it.testkit.E2EWorker;
import io.github.hyshmily.zeta.it.testkit.ZetaE2ECluster;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.FunctionCounter;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

/** End-to-end scale-out join warm-up, dual-reporting, seamless lease handoff, and early draining abort. */
@ZetaIntegrationTest
class WorkerJoinWarmupE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(8);
  private static final WindowGeometry WINDOW = WindowGeometry.of(2_000L, 16);

  @Test
  void warmingWorkerDualReceivesTrafficWithoutPromotingThenTakesOverSeamlesslyAndSupportsEarlyDrain() {
    HotKeyRule rule = new HotKeyRule("warm-default", MatchType.REGEX, ".*", 0, 0, 5L, 1L, 1_000L, 100L, null);
    RuleSet ruleSet = RuleSet.of(List.of(), rule);
    List<String> cooledKeys = new CopyOnWriteArrayList<>();
    HeatPolicy observer = new HeatPolicy() {
      @Override
      public void onCool(CoolContext context) {
        cooledKeys.add(context.key());
        context.cancelKeepWarmIfCold();
      }
    };

    try (
      ZetaE2ECluster cluster = ZetaE2ECluster.builder()
        .workers(1)
        .apps(1)
        .discoveryRefreshMs(50L)
        .customizeWorker((idx, spec) -> spec.ruleSet(ruleSet).geometry(WINDOW).warmupDurationMs(0L))
        .customizeApp((idx, spec) -> spec.hotKeyHandler(observer))
        .start()
    ) {
      cluster.awaitConnected();
      cluster.awaitAllHealthy();

      E2EWorker worker1 = cluster.worker(0);
      E2EApp app = cluster.app(0);
      String migratingKey = findMigratingKey(app.ring().getVirtualNodeCount(), worker1.nodeId(), "worker-1");

      app.zeta().tag(migratingKey, 10L);
      Await.until(
        () -> worker1.registry().isHot(migratingKey) && app.zeta().detector().isClusterHot(migratingKey),
        AWAIT_TIMEOUT
      );

      // Join worker2 (nodeId "worker-1") with a 1s warm-up (shorter than the 2s window so warm counts remain live).
      E2EWorker worker2 = cluster.startWorker(spec -> spec.ruleSet(ruleSet).geometry(WINDOW).warmupDurationMs(1_000L));
      cluster.publishEndpoints(List.of(worker1.endpoint(), worker2.endpoint()));

      Await.until(
        () ->
          app.clusterHealth().getWarmingWorkerIds().equals(Set.of(worker2.nodeId())) &&
          app.ring().getWarmingNodes().equals(Set.of(worker2.nodeId())),
        AWAIT_TIMEOUT
      );

      app.zeta().tag(migratingKey, 10L);
      Await.until(() -> worker2.detector().windowSum(migratingKey) >= 10L, AWAIT_TIMEOUT);
      assertThat(worker2.lifecycle().state()).isEqualTo(WorkerState.WARMING);
      assertThat(worker2.registry().isHot(migratingKey)).isFalse();
      assertThat(app.zeta().detector().isClusterHot(migratingKey)).isTrue();
      assertThat(app.ring().locateNode(migratingKey, app.clusterHealth())).isEqualTo(worker1.nodeId());
      assertThat(app.ring().locateWarmingOwner(migratingKey)).isEqualTo(worker2.nodeId());

      // After warm-up completes, worker2 flips ACTIVE, promotes warm keys, and takes ownership without onCool churn.
      Await.until(
        () ->
          worker2.lifecycle().state() == WorkerState.ACTIVE &&
          app.clusterHealth().getActiveWorkerIds().containsAll(Set.of(worker1.nodeId(), worker2.nodeId())) &&
          worker2.registry().isHot(migratingKey),
        AWAIT_TIMEOUT
      );
      Await.until(() -> {
        HeatLease lease = app.zeta().detector().clusterLease(migratingKey);
        return lease != null && worker2.nodeId().equals(lease.stamp().nodeId());
      }, AWAIT_TIMEOUT);
      FunctionCounter promoted = worker2
        .meterRegistry()
        .find(WorkerDetectionMetrics.METRIC_WARMUP_PROMOTED)
        .functionCounter();
      assertThat(promoted).isNotNull();
      assertThat(promoted.count()).isGreaterThanOrEqualTo(1.0);
      assertThat(cooledKeys).doesNotContain(migratingKey);

      // Early draining during WARMING removes worker3 cleanly without disturbing active Workers.
      E2EWorker worker3 = cluster.startWorker(spec -> spec.ruleSet(ruleSet).geometry(WINDOW).warmupDurationMs(60_000L));
      cluster.publishEndpoints(List.of(worker1.endpoint(), worker2.endpoint(), worker3.endpoint()));
      Await.until(() -> app.clusterHealth().getWarmingWorkerIds().equals(Set.of(worker3.nodeId())), AWAIT_TIMEOUT);

      worker3.markDraining();
      Await.until(
        () ->
          app.clusterHealth().isDraining(worker3.nodeId()) &&
          app.ring().getNodes().equals(Set.of(worker1.nodeId(), worker2.nodeId())),
        AWAIT_TIMEOUT
      );
      assertThat(worker3.lifecycle().state()).isEqualTo(WorkerState.DRAINING);
      assertThat(app.clusterHealth().getActiveWorkerIds()).containsExactlyInAnyOrder(
        worker1.nodeId(),
        worker2.nodeId()
      );
      assertThat(app.zeta().detector().isClusterHot(migratingKey)).isTrue();
    }
  }

  private static String findMigratingKey(int virtualNodes, String existingNode, String joiningNode) {
    ConsistentHashRing ring = new ConsistentHashRing(virtualNodes);
    ring.rebuild(Set.of(existingNode), Set.of(joiningNode));
    for (int i = 0; i < 10_000; i++) {
      String key = "warmup:key:" + i;
      if (joiningNode.equals(ring.locateWarmingOwner(key))) {
        return key;
      }
    }
    throw new AssertionError("No migrating key found for " + joiningNode);
  }
}
