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
package io.github.hyshmily.zeta.transport.grpc.app;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sync.local.SyncReceiver;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.Arrays;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

/** Unit tests for {@link ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher} routing and gates. */
@ZetaUnitTest
class DownlinkDispatcherTest {

  @Test
  void stopAcceptingSilencesAllDownlinkPlanes() {
    WorkerListener workerListener = mock(WorkerListener.class);
    SyncReceiver syncListener = mock(SyncReceiver.class);
    ClusterHealth healthView = mock(ClusterHealth.class);
    ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher dispatcher =
      new ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher(
        provider(workerListener),
        provider(syncListener),
        provider(healthView),
        provider(null),
        "app-1"
      );
    dispatcher.resolve();

    WireFrame decision = new WireFrame(new byte[] { WireFrame.TAG_DECISION, 1 });
    WireFrame snapshot = new WireFrame(new byte[] { WireFrame.TAG_HOT_SNAPSHOT, 1 });
    WireFrame sync = new WireFrame(new byte[] { WireFrame.TAG_SYNC, 1 });
    dispatcher.accept(decision);
    dispatcher.accept(snapshot);
    dispatcher.accept(sync);
    verify(workerListener).onFrame(decision);
    verify(workerListener).onSnapshot(snapshot);
    verify(syncListener).onFrame(sync);

    dispatcher.stopAccepting();
    dispatcher.accept(decision);
    dispatcher.accept(snapshot);
    dispatcher.accept(sync);
    dispatcher.accept(heartbeat("app-1"));

    verifyNoMoreInteractions(workerListener, syncListener);
    verifyNoInteractions(healthView);
  }

  @Test
  void onlyHeartbeatStampedWithThisTenantIsRecorded() {
    ClusterHealth healthView = mock(ClusterHealth.class);
    ConsistentHashRing ring = mock(ConsistentHashRing.class);
    ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher dispatcher =
      new ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher(
        provider(null),
        provider(null),
        provider(healthView),
        provider(ring),
        "app-1"
      );
    dispatcher.resolve();

    dispatcher.accept(heartbeat("app-1"));
    dispatcher.accept(heartbeat(null));
    dispatcher.accept(heartbeat("another-app"));
    byte[] validHeartbeat = heartbeat("app-1").bytes();
    dispatcher.accept(new WireFrame(Arrays.copyOf(validHeartbeat, validHeartbeat.length + 1)));

    dispatcher.acceptHeartbeat(new WorkerHeartbeatMessage(2L, "worker-1", 1L, "app-1"));
    dispatcher.acceptHeartbeat(new WorkerHeartbeatMessage(3L, "worker-1", 1L, "another-app"));

    verify(healthView, times(2)).onHeartbeat(any(WorkerHeartbeatMessage.class));
    verify(ring, times(2)).rebuildIfPossible(healthView);
  }

  @Test
  void onWorkerRemovedEvictsRecordAndRebuildsRing() {
    ClusterHealth healthView = mock(ClusterHealth.class);
    ConsistentHashRing ring = mock(ConsistentHashRing.class);
    ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher dispatcher =
      new ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher(
        provider(null),
        provider(null),
        provider(healthView),
        provider(ring),
        "app-1"
      );
    dispatcher.resolve();

    dispatcher.onWorkerRemoved("worker-0");

    verify(healthView).removeRecord("worker-0");
    verify(ring).rebuildIfPossible(healthView);
  }

  @Test
  void missingPlanesAndUnknownTagsAreIgnoredCleanly() {
    ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher dispatcher =
      new ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher(
        provider(null),
        provider(null),
        provider(null),
        provider(null),
        "app-1"
      );
    dispatcher.resolve();

    dispatcher.accept(new WireFrame(new byte[] { WireFrame.TAG_DECISION, 1 }));
    dispatcher.accept(new WireFrame(new byte[] { WireFrame.TAG_HOT_SNAPSHOT, 1 }));
    dispatcher.accept(new WireFrame(new byte[] { WireFrame.TAG_SYNC, 1 }));
    dispatcher.accept(heartbeat("app-1"));
    dispatcher.accept(new WireFrame(new byte[] { 99 }));
    dispatcher.onWorkerRemoved("worker-0");
  }

  private static WireFrame heartbeat(@Nullable String sender) {
    return WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(1L, "worker-1", 1L, sender));
  }

  @SuppressWarnings("unchecked")
  private static <T> ObjectProvider<T> provider(@Nullable T bean) {
    ObjectProvider<T> provider = mock(ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(bean);
    return provider;
  }
}
