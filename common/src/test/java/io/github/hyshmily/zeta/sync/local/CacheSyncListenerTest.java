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
package io.github.hyshmily.zeta.sync.local;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.junit.WithSeededRandom;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.util.List;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.Test;

/** Tests {@link SyncReceiver} filtering, self-echo dropping, collision healing, and dispatch-rejection fallback. */
@ZetaContractTest
@WithSeededRandom
class CacheSyncListenerTest {

  private static WireFrame invalidateFrame(String app, long nodeId, String origin, String key, long version) {
    return WireCodec.encodeSync(app, origin, nodeId, SyncType.INVALIDATE, 1L, version, key);
  }

  @Test
  void dropsForeignAppAndSelfEchoFramesWithoutDispatching() {
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    SyncContext context = mock(SyncContext.class);
    SyncPolicy policy = new SyncPolicy() {};
    NodeIdentity identity = NodeIdentity.resolve("self", 5);
    SyncReceiver listener = new SyncReceiver(
      new CacheSyncProperties(),
      scheduler,
      policy,
      context,
      "orders",
      null,
      identity
    );

    listener.onFrame(invalidateFrame("billing", 9L, "peer-1", "k1", 10L));
    listener.onFrame(invalidateFrame("orders", 5L, "self", "k2", 11L));
    scheduler.runAllPending();

    assertThat(listener.foreignAppDrops()).isEqualTo(1L);
    assertThat(listener.lastForeignApp()).isEqualTo("billing");
    assertThat(listener.nodeIdCollisions()).isZero();
    verify(context, never()).apply(any(), any());
    listener.destroy();
  }

  @Test
  void detectsNodeIdCollisionAndHealsIdentityAndStampClock(VirtualClock clock, RandomGenerator rng) {
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    SyncContext context = mock(SyncContext.class);
    SyncPolicy policy = new SyncPolicy() {};
    NodeIdentity identity = NodeIdentity.resolve("self", 7);
    MonotonicStampClock stampClock = new MonotonicStampClock(7L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS);
    long peerVersion = stampClock.nextStamp() + 1L;
    SyncReceiver listener = new SyncReceiver(
      new CacheSyncProperties(),
      scheduler,
      policy,
      context,
      "orders",
      stampClock,
      identity,
      () -> rng
    );

    listener.onFrame(invalidateFrame("orders", 7L, "peer-2", "k:collide", peerVersion));
    scheduler.runAllPending();

    assertThat(listener.nodeIdCollisions()).isEqualTo(1L);
    assertThat(identity.nodeId()).isNotEqualTo(7L).isBetween(0L, NodeIdentity.MAX_NODE_ID);
    long minted = stampClock.nextStamp();
    long mintedNode = (minted >>> StampClock.SEQUENCE_BITS_FOR_RANGE) & NodeIdentity.MAX_NODE_ID;
    assertThat(mintedNode).isEqualTo(identity.nodeId());
    verify(context).apply(any(), any());
    listener.destroy();
  }

  @Test
  void ignoresFramesAfterDestroyAndDecomposesBatchInvalidates() {
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    SyncContext context = mock(SyncContext.class);
    SyncPolicy policy = new SyncPolicy() {};
    NodeIdentity identity = NodeIdentity.resolve("self", 3);
    SyncReceiver listener = new SyncReceiver(
      new CacheSyncProperties(),
      scheduler,
      policy,
      context,
      "orders",
      null,
      identity
    );

    WireFrame batch = WireCodec.encodeSyncBatch(
      "orders",
      "peer-1",
      9L,
      2L,
      List.of(new SyncEntry("a", 1L), new SyncEntry("b", 2L))
    );
    listener.onFrame(batch);
    scheduler.runAllPending();
    verify(context, org.mockito.Mockito.atLeastOnce()).apply(any(), any());

    WireFrame refreshBatch = WireCodec.encodeSyncBatch(
      "orders",
      "peer-1",
      9L,
      SyncType.REFRESH,
      3L,
      List.of(new SyncEntry("ra", 4L), new SyncEntry("rb", 5L))
    );
    listener.onFrame(refreshBatch);
    scheduler.runAllPending();
    verify(context, org.mockito.Mockito.atLeast(3)).apply(any(), any());

    listener.destroy();
    listener.onFrame(invalidateFrame("orders", 9L, "peer-1", "after", 3L));
    assertThat(scheduler.pendingCount()).isZero();
    assertThat(listener.syncDispatchRejections()).isZero();
  }
}
