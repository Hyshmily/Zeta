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
 * Outbound cache-sync channel: one already-encoded sync frame, delivered to every peer instance of
 * the same application.
 *
 * <p>The publisher owns the operation, the version and the body, and hands over a finished frame; an
 * implementation owns only the cluster-wide fan-out. Fan-out is best-effort: when every Worker stream
 * refuses the frame this method returns {@code 0}, and the publisher counts it and lets the peers
 * converge through their own hard TTL rather than retrying here.
 */
@Internal
@FunctionalInterface
public interface SyncSink {
  /**
   * Publishes one sync frame to every peer of this application, including this instance when the
   * transport echoes the sender.
   *
   * @param frame the encoded frame, never {@code null}
   * @return the number of Worker streams that accepted the frame; {@code 0} when none accepted it
   */
  int send(WireFrame frame);
}
