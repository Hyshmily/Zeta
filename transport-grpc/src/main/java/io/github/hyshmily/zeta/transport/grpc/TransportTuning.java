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

/**
 * The resolved stream tuning both ends of a connection need: frame limits, the two per-session
 * outbound bounds, the HTTP/2 flow-control window and the keep-alive cadence.
 *
 * <p>Keep-alive is deliberately one value rather than a client interval plus a server permit. The
 * server rejects pings that arrive sooner than its permit, and a client's ping interval is measured
 * from its last read, which precedes the server's receipt — equal values would trip the limiter on
 * ordinary clock skew. {@link #permitKeepAliveMillis()} is therefore derived below
 * {@link #keepAliveMillis()} by a fixed margin, leaving room for that offset while still refusing a
 * peer that pings far faster than this deployment declares. The derivation holds for every legal
 * interval, including the millisecond values a test declares.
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
   * The tuning the shipped defaults resolve to, derived from the properties themselves so the two
   * can never drift apart.
   */
  private static final TransportTuning DEFAULTS = of(new TransportProperties());

  /**
   * The defaults a Worker or link uses when the deployment supplies no explicit tuning.
   *
   * @return the default tuning
   */
  public static TransportTuning defaults() {
    return DEFAULTS;
  }

  /**
   * Resolves the tuning a deployment configured.
   *
   * @param properties the bound {@code zeta.transport} block
   * @return the resolved tuning
   */
  public static TransportTuning of(TransportProperties properties) {
    long keepAlive = properties.getKeepAliveTime().toMillis();
    return new TransportTuning(
      properties.getMaxInboundMessageBytes(),
      properties.getOutboundQueue(),
      properties.getOutboundQueueBytes(),
      properties.getFlowControlWindow(),
      keepAlive,
      properties.getKeepAliveTimeout().toMillis(),
      properties.isKeepAliveWithoutCalls(),
      // A quarter-interval margin, expressed as a subtraction: a clamped lower bound of 1s made a
      // sub-second interval produce a permit above the ping it was supposed to allow, and the
      // multiplication could overflow for a very large interval. Any positive keep-alive therefore
      // yields 0 <= permit < keep-alive.
      Math.max(0L, keepAlive - Math.max(1L, keepAlive / PERMIT_DENOMINATOR))
    );
  }

  /**
   * Returns the same tuning with a different frame limit and session frame capacity.
   *
   * @param maxInbound the largest accepted frame
   * @param capacity   frames a session may queue
   * @return the adjusted tuning
   */
  public TransportTuning withFrameLimits(int maxInbound, int capacity) {
    return new TransportTuning(
      maxInbound,
      capacity,
      outboundQueueBytes,
      flowControlWindowBytes,
      keepAliveMillis,
      keepAliveTimeoutMillis,
      keepAliveWithoutCalls,
      permitKeepAliveMillis
    );
  }
}
