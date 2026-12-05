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
package io.github.hyshmily.zeta.worker.transport;

import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Test transport for the membership plane: decodes the heartbeat back out of the frame, so a test
 * reads epoch, readiness, node id and tenant from the message itself rather than from a rebuilt
 * envelope.
 *
 * <p>Every attempt is recorded, including one whose {@link SendHook} throws, exactly as a mocked
 * publisher counted invocations.
 */
public final class RecordingMembershipSink implements FrameSender {

  /** Called after an attempt is recorded; may throw to simulate a failing transport. */
  @FunctionalInterface
  public interface SendHook {
    /**
     * Inspects one send attempt.
     *
     * @param message the heartbeat handed to the sink
     * @throws InterruptedException when the test thread is interrupted while blocking
     */
    void onSend(WorkerHeartbeatMessage message) throws InterruptedException;
  }

  private final List<WorkerHeartbeatMessage> sent = new CopyOnWriteArrayList<>();

  private volatile SendHook hook;

  /** Sessions the transport reports as accepting each send; {@code 1} unless a test says otherwise. */
  private volatile int receivers = 1;

  /**
   * Sets how many sessions accept each subsequent send; {@code 0} simulates a Worker with no
   * connected App.
   *
   * @param count the receiver count to report
   * @return this sink
   */
  public RecordingMembershipSink receivers(int count) {
    this.receivers = count;
    return this;
  }

  /**
   * Installs the send hook.
   *
   * @param hook the hook to run after each attempt is recorded
   * @return this sink
   */
  public RecordingMembershipSink onSend(SendHook hook) {
    this.hook = hook;
    return this;
  }

  @Override
  public int send(WireFrame frame) {
    WorkerHeartbeatMessage message = WireCodec.decodeHeartbeat(frame);
    if (message == null) {
      throw new IllegalStateException("heartbeat frame carries no worker identity");
    }
    sent.add(message);
    SendHook current = hook;
    if (current == null) {
      return receivers;
    }
    try {
      current.onSend(message);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while sending", e);
    }
    return receivers;
  }

  /** Returns every heartbeat handed to the sink, in send order. */
  public List<WorkerHeartbeatMessage> sent() {
    return sent;
  }

  /** Returns the only heartbeat handed to the sink. */
  public WorkerHeartbeatMessage only() {
    if (sent.size() != 1) {
      throw new IllegalStateException("expected exactly one send, got " + sent.size());
    }
    return sent.get(0);
  }
}
