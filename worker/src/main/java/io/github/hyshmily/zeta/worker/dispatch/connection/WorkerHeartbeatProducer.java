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
import lombok.extern.slf4j.Slf4j;

/**
 * Stateless encoder and sender for structured Worker heartbeat frames.
 *
 * <p>Each heartbeat carries the node id, this incarnation's epoch, the sender's tenant key, and the
 * caller-supplied lifecycle state. The App's health gate reads epoch, lifecycle state, and arrival
 * cadence; a heartbeat is liveness evidence the moment it is sent, so the Worker declares itself
 * observable from its first frame — there is no start-up window in which a bound port is reported
 * as unavailable.
 *
 * <p>The epoch is node-local: {@code WorkerEpochStore} persists and increments it on each process
 * start, and the same value is stamped on this Worker's HOT/COOL decisions.
 *
 * <p>One message per call; the cadence belongs to {@code WorkerScheduling}, which owns every
 * periodic Worker task and calls {@link #sendHeartbeat(WorkerState)} from its single control-plane
 * thread. The same frame is also handed to a session that has just opened its downlink, so a
 * reconnecting or newly scaled App learns the Worker's epoch and state before the first decision
 * arrives.
 */
@Slf4j
public class WorkerHeartbeatProducer {

  /** Hands one encoded heartbeat to the transport, which reports how many sessions accepted it. */
  private final FrameSender sender;
  /** This process's immutable node id and epoch. */
  private final WorkerIdentity identity;
  /** This application's tenant key, stamped so another App on the transport can drop the heartbeat. */
  private final String appName;

  /**
   * Creates a producer that stamps its node identity and application name on every heartbeat.
   *
   * @param sender   hands one encoded heartbeat to the transport and returns the number of sessions
   *                 that accepted it
   * @param identity this process's immutable node id and epoch
   * @param appName  the sending application name; never blank
   */
  public WorkerHeartbeatProducer(FrameSender sender, WorkerIdentity identity, String appName) {
    this.appName = appName;
    this.identity = identity;
    this.sender = sender;
  }

  /**
   * Encodes one heartbeat frame carrying {@code state} for this Worker incarnation.
   *
   * @param state current lifecycle state to stamp on the wire
   * @return the frame, ready to be offered to one session or to every session of the tenant
   */
  public WireFrame heartbeatFrame(WorkerState state) {
    return WireCodec.encodeHeartbeat(
      new WorkerHeartbeatMessage(TimeSource.currentTimeMillis(), identity.nodeId(), identity.epoch(), appName, state)
    );
  }

  /**
   * Builds and sends one heartbeat carrying {@code state} to every connected App.
   *
   * <p>A failure is logged at WARN and otherwise ignored (fire-and-forget).
   *
   * @param state current lifecycle state to stamp on the wire
   */
  public void sendHeartbeat(WorkerState state) {
    try {
      sender.send(heartbeatFrame(state));
    } catch (Exception e) {
      log.warn("Scheduled sendHeartbeat failed", e);
    }
  }
}
