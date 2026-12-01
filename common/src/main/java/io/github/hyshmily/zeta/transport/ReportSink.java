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

import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.util.Internal;

/**
 * Outbound access-report channel: one already-routed batch, addressed to the Worker that owns the
 * key's ring position.
 *
 * <p>The reporter owns batching, routing and the retry-free drop policy; an implementation owns only
 * how the message reaches {@code workerNodeId}. A send may throw any {@link RuntimeException}; the
 * reporter counts it as a failed batch and keeps the window's counts out of the Worker, so an
 * implementation must not retry internally (design decisions: reporting).
 */
@Internal
public interface ReportSink {
  /**
   * Sends one batch to the given Worker node.
   *
   * @param workerNodeId the target Worker's stable node id, never {@code null}
   * @param message      the batch to send, never {@code null}
   * @throws RuntimeException when the message could not be handed to the transport
   */
  void publish(String workerNodeId, ReportMessage message);
}
