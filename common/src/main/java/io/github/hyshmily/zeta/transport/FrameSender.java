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
package io.github.hyshmily.zeta.transport;

import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import org.jspecify.annotations.Nullable;

/**
 * The Worker's outbound frame channel: one encoded frame in, matching sessions of the tenant out.
 *
 * <p>The return value is the delivery evidence a fire-and-forget plane has: a session whose
 * outbound queue is full drops the frame instead of delaying the other sessions, and a Worker with
 * no matching connected App accepts nothing at all.
 */
@Internal
@FunctionalInterface
public interface FrameSender {
  /**
   * Single connected App downlink target exposing its active {@link PrefixSubscription} for
   * snapshot filtering and direct delivery.
   */
  @Internal
  interface Target extends FrameSender {
    /** Returns the canonical subscription currently active for this session. */
    PrefixSubscription subscription();
  }

  /**
   * Offers one encoded frame to every target session represented by this sender.
   *
   * @param frame the frame to deliver
   * @return the number of sessions that accepted it; {@code 0} means no App received the frame
   */
  int send(WireFrame frame);

  /** Offers a key-scoped frame to sessions whose subscription matches {@code key}. */
  default int sendKey(String key, WireFrame frame) {
    return send(frame);
  }

  /**
   * Offers a key-scoped frame to matching sessions, excluding {@code excludeInstanceId} when
   * non-null.
   */
  default int sendKey(String key, WireFrame frame, @Nullable String excludeInstanceId) {
    return sendKey(key, frame);
  }

  /**
   * Offers a prefix-scoped frame to sessions overlapping {@code prefix}, excluding
   * {@code excludeInstanceId} when non-null.
   */
  default int sendPrefix(String prefix, WireFrame frame, @Nullable String excludeInstanceId) {
    return send(frame);
  }

  /**
   * Offers a tenant-wide frame to all connected sessions, excluding {@code excludeInstanceId} when
   * non-null.
   */
  default int sendAll(WireFrame frame, @Nullable String excludeInstanceId) {
    return send(frame);
  }

  /** Returns whether at least one connected session's subscription matches {@code key}. */
  default boolean hasSubscriberFor(String key) {
    return true;
  }
}
