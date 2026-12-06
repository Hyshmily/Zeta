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
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * Stream implementation of the report channel: one connection per Worker, addressed by the Worker
 * node id the ring already routes on.
 *
 * <p>A refused send returns {@code false}, which the reporter counts as a failed batch — the counts
 * are not retried, because a stale window is worse than a missing one.
 */
@Internal
public final class GrpcReportSink implements ReportSink {

  private final Function<String, @Nullable GrpcTransport> lookup;

  /**
   * Creates the sink.
   *
   * @param lookup returns the live transport for a Worker node id, or {@code null} when absent
   */
  public GrpcReportSink(Function<String, @Nullable GrpcTransport> lookup) {
    this.lookup = lookup;
  }

  /**
   * Sends one batch to the Worker that owns the key's ring position.
   *
   * <p>Encoding is the expensive half of a publish — a batch is tens of KiB of keys, counts and
   * strings — so a stream that cannot take a frame right now refuses before the frame exists.
   *
   * @param workerNodeId the target Worker's node id
   * @param message      the batch
   * @return {@code true} when handed to the stream, {@code false} when no link exists or the
   *         stream refused the report
   */
  @Override
  public boolean publish(String workerNodeId, ReportMessage message) {
    GrpcTransport transport = lookup.apply(workerNodeId);
    return transport != null && transport.send(() -> WireCodec.encodeReport(message));
  }
}
