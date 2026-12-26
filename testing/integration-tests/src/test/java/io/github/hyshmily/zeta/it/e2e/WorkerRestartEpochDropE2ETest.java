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

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.it.testkit.E2EApp;
import io.github.hyshmily.zeta.it.testkit.E2EWorker;
import io.github.hyshmily.zeta.it.testkit.ZetaE2ECluster;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerEpochStore;
import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Worker restart epoch bump, stale-epoch decision rejection, and reconnect {@code HOT_SNAPSHOT} restore. */
@ZetaIntegrationTest
class WorkerRestartEpochDropE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(6);

  @TempDir
  Path tempDir;

  @Test
  void dropsStaleEpochDecisionsAndRestoresCurrentEpochHotSnapshot() {
    Path epochFile = tempDir.resolve("worker-0.epoch");
    long epoch1 = WorkerEpochStore.initEpoch("worker-0", epochFile);
    long epoch2 = WorkerEpochStore.initEpoch("worker-0", epochFile);
    assertThat(epoch2).isGreaterThan(epoch1);

    try (
      ZetaE2ECluster cluster = ZetaE2ECluster.builder()
        .workers(1)
        .apps(1)
        .customizeWorker((idx, spec) -> spec.epoch(epoch1))
        .start()
    ) {
      cluster.awaitConnected();
      cluster.awaitAllHealthy();
      E2EApp app = cluster.app(0);
      E2EWorker firstWorker = cluster.worker(0);

      app.zeta().tag("hot:k1", 12L);
      Await.until(() -> app.zeta().detector().isClusterHot("hot:k1"), AWAIT_TIMEOUT);
      HeatLease firstLease = app.zeta().detector().clusterLease("hot:k1");
      assertThat(firstLease).isNotNull();
      assertThat(firstLease.stamp().epoch()).isEqualTo(epoch1);

      firstWorker.close();
      E2EWorker restarted = cluster.startReplacementWorker(0, epoch2, spec -> {});
      Await.until(() -> restarted.server().sessions().size() == 1, AWAIT_TIMEOUT);
      Await.until(() -> app.clusterHealth().epochOf("worker-0") == epoch2, AWAIT_TIMEOUT);

      assertThat(app.zeta().detector().isClusterHot("hot:k1")).isFalse();

      app
        .workerListener()
        .onFrame(
          WireCodec.encodeDecision("hot:stale", DecisionKind.HOT, 999L, epoch1, 1L, "worker-0", cluster.appName())
        );
      app.zeta().tag("hot:k2", 12L);
      Await.until(() -> restarted.registry().isHot("hot:k2"), AWAIT_TIMEOUT);
      Await.until(() -> app.zeta().detector().isClusterHot("hot:k2"), AWAIT_TIMEOUT);
      assertThat(app.zeta().detector().isClusterHot("hot:stale")).isFalse();

      E2EApp lateJoiner = cluster.startApp("app-late", 9, spec -> {});
      Await.until(() -> lateJoiner.zeta().detector().isClusterHot("hot:k2"), AWAIT_TIMEOUT);
      HeatLease restored = lateJoiner.zeta().detector().clusterLease("hot:k2");
      assertThat(restored).isNotNull();
      assertThat(restored.stamp().epoch()).isEqualTo(epoch2);
    }
  }
}
