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
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sync.local.CacheSyncListener;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

/**
 * The shutdown split and the tenant gate of the downlink: stopping the links bootstrap must silence
 * the downlink without touching the channels that still carry uplink frames, and a heartbeat that
 * names no tenant must not enter this App's health view.
 */
class DownlinkDispatcherTest {

  @Test
  void stopAcceptingSilencesTheDownlinkPlanes() {
    WorkerListener workerListener = mock(WorkerListener.class);
    CacheSyncListener syncListener = mock(CacheSyncListener.class);
    GrpcAppTransportConfiguration.DownlinkDispatcher dispatcher = new GrpcAppTransportConfiguration.DownlinkDispatcher(
      provider(workerListener),
      provider(syncListener),
      provider(null),
      provider(null),
      "app-1"
    );
    dispatcher.resolve();

    WireFrame decision = new WireFrame(new byte[] { WireFrame.TAG_DECISION, 1 });
    WireFrame sync = new WireFrame(new byte[] { WireFrame.TAG_SYNC, 1 });
    dispatcher.accept(decision);
    dispatcher.accept(sync);
    verify(workerListener).onFrame(decision);
    verify(syncListener).onFrame(sync);

    dispatcher.stopAccepting();
    dispatcher.accept(decision);
    dispatcher.accept(sync);

    verifyNoMoreInteractions(workerListener, syncListener);
  }

  /** An unlabelled heartbeat cannot be proven to belong to this tenant, so it is not evidence. */
  @Test
  void onlyAHeartbeatStampedWithThisTenantIsRecorded() {
    ClusterHealth healthView = mock(ClusterHealth.class);
    ConsistentHashRing ring = mock(ConsistentHashRing.class);
    GrpcAppTransportConfiguration.DownlinkDispatcher dispatcher = new GrpcAppTransportConfiguration.DownlinkDispatcher(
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

    verify(healthView, times(1)).onHeartbeat(any(WorkerHeartbeatMessage.class));
    verify(ring, times(1)).rebuildIfPossible(healthView);
  }

  private static WireFrame heartbeat(@Nullable String sender) {
    return WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(1L, "worker-1", 1L, sender));
  }

  @SuppressWarnings("unchecked")
  private static <T> ObjectProvider<T> provider(T bean) {
    ObjectProvider<T> provider = mock(ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(bean);
    return provider;
  }
}
