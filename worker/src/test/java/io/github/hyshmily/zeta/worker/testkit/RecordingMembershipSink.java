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
package io.github.hyshmily.zeta.worker.testkit;

import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.jspecify.annotations.Nullable;

/**
 * Recording {@link FrameSender} for the membership plane that decodes every outbound heartbeat
 * frame into a {@link WorkerHeartbeatMessage}.
 */
public final class RecordingMembershipSink implements FrameSender {

  /** Invoked after each heartbeat attempt is recorded; may block or throw to simulate faults. */
  @FunctionalInterface
  public interface SendHook {
    /**
     * Inspects one recorded heartbeat send.
     *
     * @param message the decoded heartbeat
     * @throws InterruptedException when the calling thread is interrupted while blocking
     */
    void onSend(WorkerHeartbeatMessage message) throws InterruptedException;
  }

  private final List<WorkerHeartbeatMessage> sent = new CopyOnWriteArrayList<>();

  private volatile @Nullable SendHook hook;
  private volatile int receivers = 1;

  /**
   * Configures how many sessions report accepting each subsequent send; {@code 0} simulates no
   * connected application sessions.
   */
  public RecordingMembershipSink receivers(int count) {
    this.receivers = count;
    return this;
  }

  /** Installs a hook invoked after every recorded attempt. */
  public RecordingMembershipSink onSend(@Nullable SendHook hook) {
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

  /** Returns all recorded heartbeats in send order. */
  public List<WorkerHeartbeatMessage> sent() {
    return sent;
  }

  /** Clears recorded heartbeats. */
  public void clear() {
    sent.clear();
  }

  /** Returns the sole recorded heartbeat, failing if zero or more than one were recorded. */
  public WorkerHeartbeatMessage only() {
    if (sent.size() != 1) {
      throw new IllegalStateException("expected exactly one send, got " + sent.size());
    }
    return sent.get(0);
  }
}
