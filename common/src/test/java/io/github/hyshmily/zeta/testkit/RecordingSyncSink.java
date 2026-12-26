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
package io.github.hyshmily.zeta.testkit;

import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.ToIntFunction;
import org.jspecify.annotations.Nullable;

/**
 * In-memory {@link SyncSink} capturing outbound frames in send order with configurable accept,
 * drop, failure, and forwarding modes.
 */
public final class RecordingSyncSink implements SyncSink {

  private final List<WireFrame> sent = new CopyOnWriteArrayList<>();
  private volatile @Nullable ToIntFunction<WireFrame> hook;
  private volatile @Nullable RuntimeException failure;
  private volatile int acceptedCount = 1;

  @Override
  public int send(WireFrame frame) {
    Objects.requireNonNull(frame, "frame must not be null");
    sent.add(frame);
    RuntimeException injected = failure;
    if (injected != null) {
      throw injected;
    }
    ToIntFunction<WireFrame> custom = hook;
    return custom != null ? custom.applyAsInt(frame) : acceptedCount;
  }

  /** Configures {@link #send(WireFrame)} to return {@code count} accepted streams without throwing. */
  public RecordingSyncSink accept(int count) {
    if (count < 0) {
      throw new IllegalArgumentException("count must be >= 0, got " + count);
    }
    this.failure = null;
    this.acceptedCount = count;
    return this;
  }

  /** Configures {@link #send(WireFrame)} to simulate refusal by returning {@code 0}. */
  public RecordingSyncSink drop() {
    return accept(0);
  }

  /** Configures {@link #send(WireFrame)} to throw {@code injected} after recording the frame. */
  public RecordingSyncSink failWith(RuntimeException injected) {
    this.failure = Objects.requireNonNull(injected, "injected must not be null");
    return this;
  }

  /** Installs an optional forwarding callback invoked after recording each non-failing frame. */
  public RecordingSyncSink onSend(@Nullable ToIntFunction<WireFrame> hook) {
    this.hook = hook;
    return this;
  }

  /** Returns an immutable snapshot of all captured frames in send order. */
  public List<WireFrame> frames() {
    return List.copyOf(sent);
  }

  /** Returns the sole captured frame, throwing if zero or multiple frames were recorded. */
  public WireFrame only() {
    List<WireFrame> snapshot = frames();
    if (snapshot.size() != 1) {
      throw new IllegalStateException("expected exactly one send, got " + snapshot.size());
    }
    return snapshot.get(0);
  }

  /** Returns the number of frames captured so far. */
  public int count() {
    return sent.size();
  }

  /** Removes all captured frames. */
  public void clear() {
    sent.clear();
  }

  /** Decodes a captured sync frame without tenant or self-origin filtering. */
  public static WireCodec.DecodedSync decode(WireFrame frame) {
    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, app -> true, "");
    if (decoded == null) {
      throw new IllegalStateException("recorded frame is not decodable by a peer: " + frame);
    }
    return decoded;
  }
}
