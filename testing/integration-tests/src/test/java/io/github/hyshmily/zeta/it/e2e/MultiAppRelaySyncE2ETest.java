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

import io.github.hyshmily.zeta.it.testkit.E2EApp;
import io.github.hyshmily.zeta.it.testkit.ZetaE2ECluster;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Multi-App, multi-Worker sync relay, idempotent {@code syncTargets > 1} dedup, and failover. */
@ZetaIntegrationTest
class MultiAppRelaySyncE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(5);

  @Test
  void relaysSyncIdempotentlyAcrossTwoWorkersAndFailsOverWhenOneStops() {
    try (ZetaE2ECluster cluster = ZetaE2ECluster.builder().workers(2).apps(3).syncTargets(2).start()) {
      cluster.awaitConnected();
      cluster.awaitAllHealthy();

      E2EApp app0 = cluster.app(0);
      E2EApp app1 = cluster.app(1);
      E2EApp app2 = cluster.app(2);

      app0.zeta().put("order:1", "v1");
      app1.zeta().put("order:1", "v1");
      app2.zeta().put("order:1", "v1");
      awaitNextWallTick();

      app0.zeta().put("order:1", "v2", PutPolicy.defaults());

      Await.until(() -> app1.zeta().peek("order:1") == null, AWAIT_TIMEOUT);
      Await.until(() -> app2.zeta().peek("order:1") == null, AWAIT_TIMEOUT);
      assertThat((Object) app0.zeta().peek("order:1")).isEqualTo("v2");

      app1.zeta().put("order:2", "old");
      app2.zeta().put("order:2", "old");
      app0.zeta().put("order:2", "old");
      awaitNextWallTick();

      cluster.worker(0).close();
      Await.until(() -> cluster.worker(0).server().sessions().size() == 0, AWAIT_TIMEOUT);

      app0.zeta().invalidate("order:2");

      Await.until(() -> app1.zeta().peek("order:2") == null, AWAIT_TIMEOUT);
      Await.until(() -> app2.zeta().peek("order:2") == null, AWAIT_TIMEOUT);
      assertThat((Object) app0.zeta().peek("order:2")).isNull();
    }
  }

  private static void awaitNextWallTick() {
    long seedMs = TimeSource.currentTimeMillis();
    Await.until(() -> TimeSource.currentTimeMillis() > seedMs, AWAIT_TIMEOUT);
  }
}
