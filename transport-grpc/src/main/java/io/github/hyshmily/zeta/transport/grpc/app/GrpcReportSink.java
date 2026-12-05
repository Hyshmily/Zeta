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

import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Map;

/**
 * Stream implementation of the report channel: one connection per Worker, addressed by the Worker
 * node id the ring already routes on.
 *
 * <p>A refused send is reported by throwing, which the reporter counts as a failed batch — the
 * counts are not retried, because a stale window is worse than a missing one.
 */
@Internal
public final class GrpcReportSink implements ReportSink {

  private final Map<String, GrpcTransport> transports;

  /**
   * Creates the sink.
   *
   * @param transports the live connection of each Worker node, keyed by node id
   */
  public GrpcReportSink(Map<String, GrpcTransport> transports) {
    this.transports = transports;
  }

  /**
   * Sends one batch to the Worker that owns the key's ring position.
   *
   * <p>Encoding is the expensive half of a publish — a batch is tens of KiB of keys, counts and
   * strings — so a stream that cannot take a frame right now refuses before the frame exists.
   *
   * @param workerNodeId the target Worker's node id
   * @param message      the batch
   * @throws IllegalStateException when this App has no connection to that Worker, or the stream
   *                               refused the frame
   */
  @Override
  public void publish(String workerNodeId, ReportMessage message) {
    GrpcTransport transport = transports.get(workerNodeId);
    if (transport == null) {
      throw new IllegalStateException("no stream to Worker '" + workerNodeId + "'");
    }
    if (!transport.isReady() || !transport.send(WireCodec.encodeReport(message))) {
      throw new IllegalStateException("stream to Worker '" + workerNodeId + "' refused the report");
    }
  }
}
