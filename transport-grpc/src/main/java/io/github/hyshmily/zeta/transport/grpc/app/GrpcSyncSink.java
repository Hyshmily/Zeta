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

import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Stream implementation of the cache-sync fan-out: one sync frame is offered to a small rotating
 * subset of the App's Worker connections, and the first refusal fails over to the next Worker.
 *
 * <p>In a full mesh every App instance holds a session on every Worker, so one Worker's relay
 * already reaches every peer. Crossing all {@code W} Workers delivered the same message {@code W}
 * times to every App and multiplied parsing and dispatch work by {@code W}; only a partial topology
 * (a peer connected to a Worker this instance cannot reach) needs more than one target, which is why
 * {@code zeta.transport.sync-targets} can be raised above one.
 *
 * <p>Partial delivery is success: a peer that missed the message converges through its hard TTL, and
 * the receiver's per-key version guard makes a duplicate delivery harmless.
 */
@Internal
public final class GrpcSyncSink implements SyncSink {

  private final AtomicInteger cursor = new AtomicInteger();
  private final Supplier<GrpcTransport[]> transports;
  private final int targets;

  /**
   * Creates the sink.
   *
   * @param transports supplies the current connections, as one immutable array per call
   * @param targets    how many connections one frame is offered to, at least one
   */
  public GrpcSyncSink(Supplier<GrpcTransport[]> transports, int targets) {
    this.transports = Objects.requireNonNull(transports, "transports must not be null");
    this.targets = Math.max(1, targets);
  }

  /**
   * Sends one encoded sync frame to the next target window, failing over on a refused stream.
   *
   * <p>The window starts at a rotating offset so successive frames spread across Workers; one pass
   * over the supplied array wraps past the end, so the connections before the offset are visited
   * once. The array is fixed for the whole pass: a concurrent refresh publishes a replacement
   * instead of shifting this rotation's order, so no Worker is offered the same frame twice and none
   * is skipped. A send that the transport accepts but that never reaches a peer is outside this
   * contract — the sync plane is at-most-once.
   *
   * @param frame the encoded sync frame
   * @throws IllegalStateException when no Worker accepted the frame
   */
  @Override
  public void send(WireFrame frame) {
    GrpcTransport[] current = transports.get();
    int size = current.length;
    if (size == 0) {
      throw new IllegalStateException("no Worker accepted the sync frame");
    }

    int wanted = Math.min(targets, size);
    int start = Math.floorMod(cursor.getAndIncrement(), size);
    int accepted = 0;
    for (int i = 0; i < size; i++) {
      if (current[(start + i) % size].send(frame) && ++accepted >= wanted) {
        return;
      }
    }
    if (accepted == 0) {
      throw new IllegalStateException("no Worker accepted the sync frame");
    }
  }
}
