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
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * The stream transport's knobs, under {@code zeta.transport}.
 *
 * <p>The direct stream is the only transport: every App instance connects to every Worker instead
 * of meeting at a broker, so the settings have no transport selector in front of them.
 *
 * <p>The Worker address list is static by design: a Worker cannot announce its address to an App
 * that has no connection to it yet, so discovery belongs to the deployment (a compose service name,
 * a headless Service, or a StatefulSet's stable DNS names).
 */
@Getter
@Setter
@Validated
@ConfigurationProperties("zeta.transport")
public class TransportProperties {

  /** Lower bound enforced on idle keep-alive ping interval by grpc-netty's KeepAliveManager. */
  private static final long MIN_KEEP_ALIVE_MS = 10_000L;

  /** Lower bound enforced on keep-alive ping acknowledgement timeout by grpc-netty. */
  private static final long MIN_KEEP_ALIVE_TIMEOUT_MS = 10L;

  /** Worker listen port for the stream endpoint; {@code 0} binds an ephemeral port. */
  @Min(0)
  @Max(65535)
  private int port = 9090;

  /**
   * Largest accepted frame; a report batch or a sync frame must fit. Capped at
   * {@link WireFrame#MAX_FRAME_BYTES}: the frame marshaller reads with that hard bound, so a larger
   * value would tear the stream instead of rejecting one oversized frame.
   */
  @Min(1024)
  @Max(WireFrame.MAX_FRAME_BYTES)
  private int maxInboundMessageBytes = 8 * 1024 * 1024;

  /** Per-session frame capacity of the control queue and of the sync queue; a full queue drops. */
  @Min(1)
  private int outboundQueue = 256;

  /** Per-session payload bound of the sync queue; a session over it drops instead of growing. */
  @Min(1024)
  private int outboundQueueBytes = 1024 * 1024;

  /**
   * Workers a sync frame is offered to before the send is declared failed; the first healthy Worker
   * is enough in a full mesh, and a second target restores redundancy in a partial one.
   */
  @Min(1)
  private int syncTargets = 1;

  /** Per-stream HTTP/2 flow-control window; at least the 65,535-byte HTTP/2 connection floor. */
  @Min(65_535)
  private int flowControlWindow = 256 * 1024;

  /** Interval between keep-alive pings on an idle connection; set it the same on both ends. */
  private Duration keepAliveTime = Duration.ofSeconds(30);

  /** How long a keep-alive ping may stay unanswered before the connection is torn down. */
  private Duration keepAliveTimeout = Duration.ofSeconds(10);

  /**
   * {@code grpc-netty} clamps the idle keep-alive interval up to 10 s; reject smaller settings at
   * startup so both ends agree on the true probe period.
   *
   * @return {@code true} when the configured ping interval is at least 10 s
   */
  @AssertTrue(message = "zeta.transport.keep-alive-time must be >= 10s")
  public boolean isKeepAliveTimeValid() {
    return keepAliveTime != null && keepAliveTime.toMillis() >= MIN_KEEP_ALIVE_MS;
  }

  /**
   * {@code grpc-netty} clamps the ping timeout up to 10 ms; reject smaller settings at startup.
   *
   * @return {@code true} when the configured ping timeout is at least 10 ms
   */
  @AssertTrue(message = "zeta.transport.keep-alive-timeout must be >= 10ms")
  public boolean isKeepAliveTimeoutValid() {
    return keepAliveTimeout != null && keepAliveTimeout.toMillis() >= MIN_KEEP_ALIVE_TIMEOUT_MS;
  }

  /** Whether to ping while no call is active, so a half-open connection is detected. */
  private boolean keepAliveWithoutCalls = true;

  /** Workers this App connects to, each with the node id its heartbeats carry. */
  @NotNull
  @Valid
  private List<Worker> workers = new ArrayList<>();

  /**
   * Where the Worker endpoints come from. The default is SRV discovery: a Kubernetes App that names
   * its headless Service needs no endpoint list at all. A deployment with a fixed list opts into
   * {@link Discovery#STATIC}.
   */
  @NotNull
  private Discovery discovery = Discovery.DNS;

  /** SRV discovery settings; read only when {@link #discovery} is {@link Discovery#DNS}. */
  @Valid
  private final Dns dns = new Dns();

  /** The endpoint source of the App's Worker connections. */
  public enum Discovery {
    /** The declared {@code workers[]} list, resolved once. */
    STATIC,

    /**
     * SRV records of a Kubernetes headless Service, refreshed on a cadence. Requires every Worker's
     * {@code zeta.worker.node-id} to equal its StatefulSet pod name.
     */
    DNS,
  }

  /** SRV discovery settings. */
  @Getter
  @Setter
  public static class Dns {

    /**
     * The headless Service to query, fully qualified:
     * {@code zeta-worker.<namespace>.svc.cluster.local}.
     */
    @NotNull
    private String service = "";

    /** The Service port name whose SRV records are read; must match the Service's port name. */
    @NotBlank
    private String portName = "stream";

    /** How often the SRV records are re-read; new pods appear within roughly this window. */
    private Duration refreshInterval = Duration.ofSeconds(30);

    /**
     * A zero or negative interval asks CoreDNS for the SRV record on every scheduling pass; the
     * discovery loop is not a retry budget and must not become one.
     *
     * @return {@code true} when the configured refresh interval is at least one millisecond
     */
    @AssertTrue(message = "zeta.transport.dns.refresh-interval must be >= 1ms")
    public boolean isRefreshIntervalPositive() {
      return refreshInterval != null && refreshInterval.toMillis() >= 1L;
    }
  }

  /** One Worker endpoint as the deployment declares it. */
  @Getter
  @Setter
  public static class Worker {

    /** The node id this Worker stamps on decisions and heartbeats; must match its own config. */
    @NotBlank
    private String nodeId = "";

    /** {@code host:port} of the Worker's stream endpoint. */
    @NotBlank
    private String address = "";
  }
}
