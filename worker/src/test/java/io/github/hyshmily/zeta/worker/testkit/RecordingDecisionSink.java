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

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.wire.ByteReader;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.jspecify.annotations.Nullable;

/**
 * Recording {@link FrameSender} for the decision plane that decodes the encoded tuple positionally,
 * so tests observe producer-side edge cases without receiver validation masking them.
 */
public final class RecordingDecisionSink implements FrameSender {

  /** One recorded decision send attempt. */
  public record Sent(String cacheKey, DecisionKind kind, long decisionVersion) {}

  /** Invoked after each attempt is recorded; may block or throw to simulate transport faults. */
  @FunctionalInterface
  public interface SendHook {
    /**
     * Inspects one recorded decision send.
     *
     * @param record the recorded send
     * @throws InterruptedException when the calling thread is interrupted while blocking
     */
    void onSend(Sent record) throws InterruptedException;
  }

  private final List<Sent> sent = new CopyOnWriteArrayList<>();

  private volatile @Nullable SendHook hook;
  private volatile int receivers = 1;

  /**
   * Configures how many sessions report accepting each subsequent send; {@code 0} simulates no
   * connected application sessions.
   */
  public RecordingDecisionSink receivers(int count) {
    this.receivers = count;
    return this;
  }

  /** Installs a hook invoked after every recorded attempt. */
  public RecordingDecisionSink onSend(@Nullable SendHook hook) {
    this.hook = hook;
    return this;
  }

  @Override
  public int send(WireFrame frame) {
    ByteReader reader = new ByteReader(frame.bytes(), 1);
    reader.readNullableString();
    DecisionKind kind = WireCodec.decodeDecisionKind(reader.readByte());
    long version = reader.readLong();
    reader.readLong();
    reader.readLong();
    reader.readNullableString();
    Sent record = new Sent(reader.readString(), kind, version);
    sent.add(record);
    SendHook current = hook;
    if (current == null) {
      return receivers;
    }
    try {
      current.onSend(record);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while sending", e);
    }
    return receivers;
  }

  /** Returns all recorded attempts in send order. */
  public List<Sent> sent() {
    return sent;
  }

  /** Clears recorded attempts. */
  public void clear() {
    sent.clear();
  }

  /** Returns the sole recorded attempt, failing if zero or more than one were recorded. */
  public Sent only() {
    if (sent.size() != 1) {
      throw new IllegalStateException("expected exactly one send, got " + sent.size());
    }
    return sent.get(0);
  }
}
