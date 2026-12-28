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
package io.github.hyshmily.zeta.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Tests {@link NodeIdentity#reassignNodeId(long)} bounds, visibility, and instance stability. */
@ZetaUnitTest
@SuppressWarnings({ "FutureReturnValueIgnored" })
class NodeIdentityCollisionAndReassignTest {

  @Test
  void reassignMovesNodeIdAcrossTenBitBoundaryAndPreservesInstanceId() {
    NodeIdentity identity = NodeIdentity.resolve("node-a", 7);

    identity.reassignNodeId(0L);
    assertThat(identity.nodeId()).isZero();
    assertThat(identity.instanceId()).isEqualTo("node-a");

    identity.reassignNodeId(NodeIdentity.MAX_NODE_ID);
    assertThat(identity.nodeId()).isEqualTo(NodeIdentity.MAX_NODE_ID);
    assertThat(identity.toString()).contains("node-a").contains(String.valueOf(NodeIdentity.MAX_NODE_ID));
  }

  @Test
  void reassignRejectsOutOfRangeValuesWithoutMutatingExistingId() {
    NodeIdentity identity = NodeIdentity.resolve("node-b", 42);

    assertThatThrownBy(() -> identity.reassignNodeId(-1L)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> identity.reassignNodeId(NodeIdentity.MAX_NODE_ID + 1L)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThat(identity.nodeId()).isEqualTo(42L);
  }

  @Test
  void concurrentReassignAlwaysPublishesValidTenBitIds() throws Exception {
    NodeIdentity identity = NodeIdentity.resolve("node-c", 1);
    int threads = 4;
    int rounds = 500;
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(threads);
    AtomicInteger invalid = new AtomicInteger();
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (int t = 0; t < threads; t++) {
        long base = t * 200L;
        pool.submit(() -> {
          try {
            start.await();
            for (int i = 0; i < rounds; i++) {
              long next = (base + i) & NodeIdentity.MAX_NODE_ID;
              identity.reassignNodeId(next);
              long observed = identity.nodeId();
              if (observed < 0L || observed > NodeIdentity.MAX_NODE_ID) {
                invalid.incrementAndGet();
              }
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            done.countDown();
          }
        });
      }
      start.countDown();
      assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
    assertThat(invalid.get()).isZero();
    assertThat(identity.nodeId()).isBetween(0L, NodeIdentity.MAX_NODE_ID);
  }
}
