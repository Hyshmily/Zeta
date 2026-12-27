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
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

/** Verifies draining heartbeats remove a Worker from routing while preserving tail COOL delivery. */
@ZetaIntegrationTest
class WorkerDrainingHandoverE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(6);

  private record CoolObservation(String key, @Nullable HeatLease endedLease, HeatLease.@Nullable EndReason endReason) {}

  @Test
  void drainingRemovesWorkerFromRingRoutesNewReportsToSurvivorAndDeliversTailCool() {
    HotKeyRule expireRule = new HotKeyRule("expire-fast", MatchType.REGEX, ".*", 0, 0, 5L, 0L, 0L, 400L, null);
    List<CoolObservation> cools = new CopyOnWriteArrayList<>();
    HeatPolicy observer = new HeatPolicy() {
      @Override
      public void onCool(CoolContext context) {
        cools.add(new CoolObservation(context.key(), context.endedLease(), context.endReason()));
        context.cancelKeepWarmIfCold();
      }
    };

    try (
      ZetaE2ECluster cluster = ZetaE2ECluster.builder()
        .workers(2)
        .apps(1)
        .customizeWorker((idx, spec) -> spec.ruleSet(RuleSet.of(List.of(), expireRule)))
        .customizeApp((idx, spec) -> spec.hotKeyHandler(observer))
        .start()
    ) {
      cluster.awaitConnected();
      cluster.awaitAllHealthy();

      E2EWorker worker1 = cluster.worker(0);
      E2EWorker worker2 = cluster.worker(1);
      E2EApp app = cluster.app(0);

      Await.until(() -> app.ring().getNodes().equals(Set.of(worker1.nodeId(), worker2.nodeId())), AWAIT_TIMEOUT);
      String keyOnWorker1 = findKeyOwnedBy(app, worker1.nodeId());

      app.zeta().tag(keyOnWorker1, 12L);
      Await.until(() -> worker1.registry().isHot(keyOnWorker1), AWAIT_TIMEOUT);
      Await.until(() -> app.zeta().detector().isClusterHot(keyOnWorker1), AWAIT_TIMEOUT);

      worker1.markDraining();
      worker1.stopAccepting();

      Await.until(
        () ->
          app.clusterHealth().isDraining(worker1.nodeId()) &&
          app.clusterHealth().getRoutableWorkerIds().equals(Set.of(worker2.nodeId())) &&
          app.ring().getNodes().equals(Set.of(worker2.nodeId())),
        AWAIT_TIMEOUT
      );

      assertThat(app.clusterHealth().isCurrentIncarnation(worker1.nodeId(), worker1.epoch())).isTrue();
      assertThat(app.clusterHealth().isDraining(worker1.nodeId())).isTrue();
      assertThat(app.ring().locateNode(keyOnWorker1, app.clusterHealth())).isEqualTo(worker2.nodeId());
      for (int i = 0; i < 64; i++) {
        assertThat(app.ring().locateNode("handover:probe:" + i, app.clusterHealth())).isEqualTo(worker2.nodeId());
      }

      for (int i = 0; i < 20; i++) {
        app.zeta().tag("post:drain:" + i, 10L);
      }
      Await.until(() -> allPostDrainKeysReached(worker2), AWAIT_TIMEOUT);
      for (int i = 0; i < 20; i++) {
        assertThat(worker1.detector().windowSum("post:drain:" + i)).isZero();
      }

      Await.until(() -> !worker1.registry().isHot(keyOnWorker1), AWAIT_TIMEOUT);
      Await.until(() -> !app.zeta().detector().isClusterHot(keyOnWorker1), AWAIT_TIMEOUT);
      Await.until(() -> cools.stream().anyMatch(c -> keyOnWorker1.equals(c.key())), AWAIT_TIMEOUT);

      assertThat(cools)
        .filteredOn(c -> keyOnWorker1.equals(c.key()))
        .anySatisfy(c -> {
          assertThat(c.endedLease()).isNotNull();
          assertThat(c.endReason()).isEqualTo(HeatLease.EndReason.COOL);
        });
      assertThat(cools).extracting(CoolObservation::endReason).doesNotContain(HeatLease.EndReason.INCARNATION_DEAD);
    }
  }

  private static String findKeyOwnedBy(E2EApp app, String nodeId) {
    for (int i = 0; i < 1_000; i++) {
      String candidate = "drain:key:" + i;
      if (nodeId.equals(app.ring().locateNode(candidate))) {
        return candidate;
      }
    }
    throw new IllegalStateException("No candidate key hashed to " + nodeId);
  }

  private static boolean allPostDrainKeysReached(E2EWorker worker) {
    for (int i = 0; i < 20; i++) {
      if (worker.detector().windowSum("post:drain:" + i) < 10L) {
        return false;
      }
    }
    return true;
  }
}
