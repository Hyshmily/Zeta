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
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Duplicate 10-bit nodeId collision detection and atomic {@link NodeIdentity} + {@link StampClock} heal. */
@ZetaIntegrationTest
class NodeIdentityCollisionHealE2ETest {

  private static final int COLLIDING_NODE_ID = 42;
  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(5);

  @Test
  void detectsDuplicateNodeIdOnSyncFrameAndHealsIdentityAndStampClockTogether() {
    try (
      ZetaE2ECluster cluster = ZetaE2ECluster.builder()
        .workers(1)
        .apps(2)
        .customizeApp((idx, spec) -> spec.properties(props -> {}))
        .start()
    ) {
      cluster.awaitConnected();
      cluster.awaitAllHealthy();

      E2EApp app0 = cluster.app(0);
      E2EApp app1 = cluster.app(1);
      app0.identity().reassignNodeId(COLLIDING_NODE_ID);
      app0.stampClock().reassignNodeId(COLLIDING_NODE_ID);
      app1.identity().reassignNodeId(COLLIDING_NODE_ID);
      app1.stampClock().reassignNodeId(COLLIDING_NODE_ID);

      // Seed app1 locally: a synced put here would let app0 observe the collision first and heal
      // itself, so app0's later frame would no longer carry the colliding id when app1 reads it.
      app1.zeta().put("shared:k", "old", PutPolicy.localOnly());
      app0.zeta().put("shared:k", "new", PutPolicy.defaults());

      Await.until(() -> app1.syncListener().nodeIdCollisions() >= 1L, AWAIT_TIMEOUT);
      Await.until(() -> app1.zeta().peek("shared:k") == null, AWAIT_TIMEOUT);

      long healedNodeId = app1.identity().nodeId();
      assertThat(healedNodeId).isNotEqualTo(COLLIDING_NODE_ID);
      long nextStamp = app1.stampClock().nextStamp();
      long embeddedNodeId = (nextStamp >>> StampClock.SEQUENCE_BITS_FOR_RANGE) & NodeIdentity.MAX_NODE_ID;
      assertThat(embeddedNodeId).isEqualTo(healedNodeId);
      assertThat(app0.identity().nodeId()).isBetween(0L, NodeIdentity.MAX_NODE_ID);
    }
  }
}
