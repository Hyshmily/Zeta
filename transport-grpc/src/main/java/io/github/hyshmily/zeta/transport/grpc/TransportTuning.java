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
package io.github.hyshmily.zeta.transport.grpc;

import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;

/**
 * Resolved stream tuning shared by both ends of a connection: frame cap, per-session outbound
 * bounds, HTTP/2 flow-control window, keep-alive cadence, and Worker downlink micro-batch linger.
 *
 * <p>{@link #permitKeepAliveMillis()} stays strictly below {@link #keepAliveMillis()} so ordinary
 * clock skew between client read time and server receipt never trips {@code too_many_pings}.
 *
 * @param maxInboundMessageBytes largest frame either end accepts
 * @param outboundCapacity       frames a Worker session may queue in each of its control and sync queues
 * @param outboundQueueBytes     payload bytes a Worker session may queue in its sync queue
 * @param flowControlWindowBytes per-stream HTTP/2 window bounding bytes buffered before delivery
 * @param keepAliveMillis        interval between keep-alive pings on an idle connection
 * @param keepAliveTimeoutMillis how long a ping may stay unanswered before tearing down the connection
 * @param keepAliveWithoutCalls  whether pings are sent while no call is active
 * @param permitKeepAliveMillis  fastest ping interval the server accepts from a client
 * @param batchLingerMillis      Worker downlink coalesce linger in milliseconds ({@code 0} disables linger)
 */
@Internal
public record TransportTuning(
  int maxInboundMessageBytes,
  int outboundCapacity,
  int outboundQueueBytes,
  int flowControlWindowBytes,
  long keepAliveMillis,
  long keepAliveTimeoutMillis,
  boolean keepAliveWithoutCalls,
  long permitKeepAliveMillis,
  long batchLingerMillis
) {
  private static final long MAX_PERMIT_KEEP_ALIVE_MS = 7_500L;
  private static final long MAX_BATCH_LINGER_MS = 100L;
  private static final long PERMIT_DENOMINATOR = 4L;

  /**
   * Validates record invariants for direct construction.
   *
   * @throws IllegalArgumentException when a value lies outside its supported range
   */
  public TransportTuning {
    if (maxInboundMessageBytes < 1024 || maxInboundMessageBytes > WireFrame.MAX_FRAME_BYTES) {
      throw new IllegalArgumentException(
        "maxInboundMessageBytes must be in [1024, " + WireFrame.MAX_FRAME_BYTES + "], got " + maxInboundMessageBytes
      );
    }
    if (outboundCapacity < 1) {
      throw new IllegalArgumentException("outboundCapacity must be >= 1, got " + outboundCapacity);
    }
    if (outboundQueueBytes < 1024) {
      throw new IllegalArgumentException("outboundQueueBytes must be >= 1024, got " + outboundQueueBytes);
    }
    if (flowControlWindowBytes < 65_535) {
      throw new IllegalArgumentException("flowControlWindowBytes must be >= 65535, got " + flowControlWindowBytes);
    }
    if (keepAliveMillis < 10_000L) {
      throw new IllegalArgumentException("keepAliveMillis must be >= 10000, got " + keepAliveMillis);
    }
    if (keepAliveTimeoutMillis < 10L) {
      throw new IllegalArgumentException("keepAliveTimeoutMillis must be >= 10, got " + keepAliveTimeoutMillis);
    }
    if (permitKeepAliveMillis < 0L || permitKeepAliveMillis >= keepAliveMillis) {
      throw new IllegalArgumentException(
        "permitKeepAliveMillis must be in [0, keepAliveMillis), got " +
          permitKeepAliveMillis +
          " with keepAliveMillis=" +
          keepAliveMillis
      );
    }
    if (batchLingerMillis < 0L || batchLingerMillis > MAX_BATCH_LINGER_MS) {
      throw new IllegalArgumentException(
        "batchLingerMillis must be in [0, " + MAX_BATCH_LINGER_MS + "], got " + batchLingerMillis
      );
    }
  }

  /**
   * Resolves stream tuning from bound {@code zeta.transport} properties.
   *
   * @param properties the bound {@code zeta.transport} block
   * @return the resolved tuning
   */
  public static TransportTuning of(TransportProperties properties) {
    long keepAlive = properties.keepAliveTimeMillis();
    long derivedPermit = Math.max(0L, keepAlive - Math.max(1L, keepAlive / PERMIT_DENOMINATOR));
    return new TransportTuning(
      properties.maxFrameBytes(),
      TransportProperties.DEFAULT_OUTBOUND_QUEUE,
      TransportProperties.DEFAULT_OUTBOUND_QUEUE_BYTES,
      TransportProperties.DEFAULT_FLOW_CONTROL_WINDOW,
      keepAlive,
      properties.keepAliveTimeoutMillis(),
      true,
      Math.min(MAX_PERMIT_KEEP_ALIVE_MS, derivedPermit),
      properties.batchLingerMillis()
    );
  }
}
