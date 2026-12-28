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
import io.github.hyshmily.zeta.it.testkit.E2EWorker;
import io.github.hyshmily.zeta.it.testkit.ZetaE2ECluster;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Cold-starting an App with zero Workers and dynamically joining once a Worker appears in discovery. */
@ZetaIntegrationTest
class AppColdStartDynamicJoinE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(6);

  @Test
  void servesLocallyWithZeroWorkersThenConnectsAndPromotesWhenWorkerJoins() {
    try (ZetaE2ECluster cluster = ZetaE2ECluster.builder().workers(0).apps(1).discoveryRefreshMs(50L).start()) {
      E2EApp app = cluster.app(0);
      assertThat(app.links().snapshot()).isEmpty();
      assertThat(app.clusterHealth().isClusterHealthy()).isFalse();
      assertThat(app.ring().getNodes()).isEmpty();
      assertThat(app.zeta().get("cold:local", () -> "ok")).isEqualTo("ok");

      E2EWorker joined = cluster.startWorker(spec -> {});
      cluster.publishEndpoints(List.of(joined.endpoint()));

      Await.until(() -> joined.server().sessions().size() == 1, AWAIT_TIMEOUT);
      Await.until(() -> app.clusterHealth().isClusterHealthy(), AWAIT_TIMEOUT);
      Await.until(() -> app.ring().getNodes().contains(joined.nodeId()), AWAIT_TIMEOUT);

      app.zeta().tag("dyn:hot", 12L);
      Await.until(() -> joined.registry().isHot("dyn:hot"), AWAIT_TIMEOUT);
      Await.until(() -> app.zeta().detector().isClusterHot("dyn:hot"), AWAIT_TIMEOUT);
    }
  }
}
