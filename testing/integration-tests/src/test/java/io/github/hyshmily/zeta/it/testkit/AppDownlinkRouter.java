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
package io.github.hyshmily.zeta.it.testkit;

import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.local.SyncReceiver;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.transport.AppIsolationFilter;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Routes inbound downlink frames to the App's decision, sync, health, and ring planes. */
public final class AppDownlinkRouter implements Consumer<WireFrame> {

  private static final Logger log = LoggerFactory.getLogger(AppDownlinkRouter.class);

  private final AppIsolationFilter isolation;
  private final ConsistentHashRing ring;
  private final HealthView healthView;
  private volatile @Nullable SyncReceiver syncListener;
  private volatile @Nullable WorkerListener workerListener;
  private volatile boolean accepting = true;

  public AppDownlinkRouter(HealthView healthView, ConsistentHashRing ring, @Nullable String appName) {
    this.ring = ring;
    this.healthView = healthView;
    this.isolation = new AppIsolationFilter(appName);
  }

  /** Attaches the resolved App listeners before links start. */
  public void attach(WorkerListener workerListener, SyncReceiver syncListener) {
    this.syncListener = syncListener;
    this.workerListener = workerListener;
  }

  /** Refuses subsequent inbound downlink frames without touching outbound channels. */
  public void stopAccepting() {
    accepting = false;
  }

  /** Evicts a Worker removed from discovery and reconciles the routing ring. */
  public void onWorkerRemoved(String nodeId) {
    healthView.removeRecord(nodeId);
    ring.rebuildIfPossible(healthView);
  }

  /** Returns the cumulative count of foreign heartbeat frames dropped by this router. */
  public long foreignHeartbeatDrops() {
    return isolation.drops();
  }

  @Override
  public void accept(WireFrame frame) {
    if (!accepting) {
      return;
    }
    switch (frame.tag()) {
      case WireFrame.TAG_DECISION -> {
        WorkerListener listener = workerListener;
        if (listener != null) {
          listener.onFrame(frame);
        }
      }
      case WireFrame.TAG_HOT_SNAPSHOT -> {
        WorkerListener listener = workerListener;
        if (listener != null) {
          listener.onSnapshot(frame);
        }
      }
      case WireFrame.TAG_SYNC -> {
        SyncReceiver listener = syncListener;
        if (listener != null) {
          listener.onFrame(frame);
        }
      }
      case WireFrame.TAG_HEARTBEAT -> {
        WorkerHeartbeatMessage heartbeat = WireCodec.decodeHeartbeat(frame);
        if (heartbeat == null || isolation.dropIfForeign(heartbeat.appName(), log, "worker heartbeat")) {
          return;
        }
        healthView.onHeartbeat(heartbeat);
        ring.rebuildIfPossible(healthView);
      }
      default -> log.debug("Unhandled downlink wire frame tag {}", frame.tag());
    }
  }
}
