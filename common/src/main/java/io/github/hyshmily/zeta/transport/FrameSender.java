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

import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;

/**
 * The Worker's outbound frame channel: one encoded frame in, every session of the tenant out.
 *
 * <p>The return value is the delivery evidence a fire-and-forget plane has: a session whose
 * outbound queue is full drops the frame instead of delaying the other sessions, and a Worker with
 * no connected App accepts nothing at all. The transport reports both as a lower count instead of
 * throwing, so the producer can distinguish "the cluster was told" from "the frame went nowhere".
 */
@Internal
@FunctionalInterface
public interface FrameSender {
  /**
   * Offers one encoded frame to every connected session of the tenant.
   *
   * @param frame the frame to deliver
   * @return the number of sessions that accepted it; {@code 0} means no App received the frame
   */
  int send(WireFrame frame);
}
