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
 * The resolved stream tuning both ends of a connection need: frame limits, the two per-session
 * outbound bounds, the HTTP/2 flow-control window and the keep-alive cadence.
 *
 * <p>Keep-alive is deliberately one value rather than a client interval plus a server permit. The
 * server rejects pings that arrive sooner than its permit, and a client's ping interval is measured
 * from its last read, which precedes the server's receipt — equal values would trip the limiter on
 * ordinary clock skew. {@link #permitKeepAliveMillis()} is therefore derived below
 * {@link #keepAliveMillis()} by a fixed margin, leaving room for that offset while still refusing a
 * peer that pings far faster than this deployment declares.
 *
 * @param maxInboundMessageBytes the largest frame either end accepts
 * @param outboundCapacity       frames a Worker session may queue in each of its control and sync queues
 * @param outboundQueueBytes     payload bytes a Worker session may queue in its sync queue
 * @param flowControlWindowBytes per-stream HTTP/2 window; bounds bytes buffered before delivery
 * @param keepAliveMillis        interval between keep-alive pings on an idle connection
 * @param keepAliveTimeoutMillis how long a ping may stay unanswered before the connection is closed
 * @param keepAliveWithoutCalls  whether pings are sent while no call is active
 * @param permitKeepAliveMillis  the fastest ping interval the server accepts from a client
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
  long permitKeepAliveMillis
) {
  /** Divisor of the margin the server leaves below the client's ping interval. */
  private static final long PERMIT_DENOMINATOR = 4L;

  /**
   * Ceiling on the Worker's keep-alive permit interval so a peer running the minimum 10 s
   * keep-alive is never rejected with {@code GOAWAY too_many_pings} during rolling upgrades.
   */
  private static final long MAX_PERMIT_KEEP_ALIVE_MS = 7_500L;

  /**
   * Validates the record's invariants for direct constructions, mirroring the property bounds so a
   * hand-built tuning cannot configure a server grpc-netty clamps differently from what it says.
   *
   * @throws IllegalArgumentException when a value is outside its supported range or the permit
   *                                  reaches the ping interval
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
  }

  /**
   * Resolves the tuning a deployment configured.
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
      Math.min(MAX_PERMIT_KEEP_ALIVE_MS, derivedPermit)
    );
  }
}
