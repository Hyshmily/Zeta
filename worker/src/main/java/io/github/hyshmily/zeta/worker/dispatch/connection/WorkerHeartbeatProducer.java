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
package io.github.hyshmily.zeta.worker.dispatch.connection;

import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.Objects;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;

/**
 * Stateless encoder and sender for structured Worker heartbeat frames.
 *
 * <p>Each heartbeat carries the node id, this incarnation's epoch, the sender's tenant key, and the
 * lifecycle state supplied by {@code stateSupplier}. The same frame is broadcast periodically from
 * the single control-plane thread and unicast when a new App session opens its downlink.
 */
@Slf4j
public class WorkerHeartbeatProducer {

  /** Hands one encoded heartbeat to the transport, which reports how many sessions accepted it. */
  private final FrameSender sender;
  /** Supplies the incarnation's current lifecycle state on every encoded frame. */
  private final Supplier<WorkerState> stateSupplier;
  /** This process's immutable node id and epoch. */
  private final WorkerIdentity identity;
  /** This application's tenant key, stamped so another App on the transport can drop the heartbeat. */
  private final String appName;

  /**
   * Creates a producer that always stamps {@link WorkerState#ACTIVE}.
   *
   * @param sender   hands one encoded heartbeat to the transport
   * @param identity this process's immutable node id and epoch
   * @param appName  the sending application name; never blank
   */
  public WorkerHeartbeatProducer(FrameSender sender, WorkerIdentity identity, String appName) {
    this(sender, identity, appName, () -> WorkerState.ACTIVE);
  }

  /**
   * Creates a producer that reads the current {@link WorkerState} from {@code stateSupplier}.
   *
   * @param sender        hands one encoded heartbeat to the transport
   * @param identity      this process's immutable node id and epoch
   * @param appName       the sending application name; never blank
   * @param stateSupplier supplies the non-null lifecycle state encoded on each frame
   */
  public WorkerHeartbeatProducer(
    FrameSender sender,
    WorkerIdentity identity,
    String appName,
    Supplier<WorkerState> stateSupplier
  ) {
    this.appName = appName;
    this.identity = identity;
    this.sender = sender;
    this.stateSupplier = Objects.requireNonNull(stateSupplier, "stateSupplier must not be null");
  }

  /**
   * Encodes one heartbeat frame for this Worker incarnation.
   *
   * @return the frame, ready to be offered to one session or to every session of the tenant
   */
  public WireFrame heartbeatFrame() {
    return WireCodec.encodeHeartbeat(
      new WorkerHeartbeatMessage(
        TimeSource.currentTimeMillis(),
        identity.nodeId(),
        identity.epoch(),
        appName,
        stateSupplier.get()
      )
    );
  }

  /**
   * Builds and sends one heartbeat to every connected App.
   *
   * <p>A failure is logged at WARN and otherwise ignored (fire-and-forget).
   */
  public void sendHeartbeat() {
    try {
      sender.send(heartbeatFrame());
    } catch (Exception e) {
      log.warn("Scheduled sendHeartbeat failed", e);
    }
  }
}
