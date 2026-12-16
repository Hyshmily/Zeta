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

import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.wire.ByteReader;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Test transport for the decision plane: reads the tuple back out of the encoded frame, so a test
 * observes the decided key, the kind and the causal version as the peer would.
 *
 * <p>The fields are read positionally instead of through {@code WireCodec.decodeDecision}: the
 * decoder applies the receiver's validation, and a test that exercises a producer-side edge (an
 * empty key, a zero version) must still observe what was sent.
 *
 * <p>Every attempt is recorded, including one whose {@link SendHook} throws, exactly as a mocked
 * publisher counted invocations. The hook lets a test block inside a send or simulate a transport
 * failure.
 */
public final class RecordingDecisionSink implements FrameSender {

  /** One recorded send. */
  public record Sent(String cacheKey, DecisionKind kind, long decisionVersion) {}

  /** Called after an attempt is recorded; may block or throw to simulate a failing transport. */
  @FunctionalInterface
  public interface SendHook {
    /**
     * Inspects one send attempt.
     *
     * @param record the recorded send
     * @throws InterruptedException when the test thread is interrupted while blocking
     */
    void onSend(Sent record) throws InterruptedException;
  }

  private final List<Sent> sent = new CopyOnWriteArrayList<>();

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
  public RecordingDecisionSink receivers(int count) {
    this.receivers = count;
    return this;
  }

  /**
   * Installs the send hook.
   *
   * @param hook the hook to run after each attempt is recorded
   * @return this sink
   */
  public RecordingDecisionSink onSend(SendHook hook) {
    this.hook = hook;
    return this;
  }

  @Override
  public int send(WireFrame frame) {
    byte[] bytes = frame.bytes();
    ByteReader reader = new ByteReader(bytes, 1);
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

  /** Returns every attempt handed to the sink, in send order. */
  public List<Sent> sent() {
    return sent;
  }

  /** Returns the only send handed to the sink. */
  public Sent only() {
    if (sent.size() != 1) {
      throw new IllegalStateException("expected exactly one send, got " + sent.size());
    }
    return sent.get(0);
  }
}
