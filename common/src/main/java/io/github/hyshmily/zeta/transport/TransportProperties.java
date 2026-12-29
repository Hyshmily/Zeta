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

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.StringUtils;
import org.springframework.util.unit.DataSize;
import org.springframework.validation.annotation.Validated;

/**
 * Direct-stream transport settings bound from {@code zeta.transport}.
 *
 * <p>Worker endpoints live on {@code zeta.workers} (or a {@link WorkerDiscovery} bean); this class
 * carries listener port, frame cap, keep-alive timings, discovery refresh cadence, ordered shared
 * auth tokens, and optional TLS credentials or Spring Boot SSL bundle settings.
 */
@Internal
@Getter
@Setter
@Validated
@ConfigurationProperties("zeta.transport")
public class TransportProperties {

  /** Default Worker gRPC listen port. */
  public static final int DEFAULT_PORT = 9090;

  /** Default per-session frame capacity of the control and sync outbound queues. */
  public static final int DEFAULT_OUTBOUND_QUEUE = 256;

  /** Default per-session payload byte bound of the sync outbound queue. */
  public static final int DEFAULT_OUTBOUND_QUEUE_BYTES = 1024 * 1024;

  /** Default number of Workers offered each sync frame before failing the send. */
  public static final int DEFAULT_SYNC_TARGETS = 1;

  /** Default per-stream HTTP/2 flow-control window in bytes. */
  public static final int DEFAULT_FLOW_CONTROL_WINDOW = 256 * 1024;

  /** Default Worker downlink micro-batch linger duration. */
  public static final Duration DEFAULT_BATCH_LINGER = Duration.ofMillis(2);

  /** gRPC metadata header carrying the shared cluster auth token. */
  public static final String AUTH_HEADER = "x-zeta-auth";

  private static final long MIN_FRAME_BYTES = 1024L;
  private static final long MAX_BATCH_LINGER_MS = 100L;
  private static final long MIN_KEEP_ALIVE_MS = 10_000L;
  private static final long MIN_KEEP_ALIVE_TIMEOUT_MS = 10L;
  private static final long DEFAULT_MAX_FRAME_BYTES = 8L * 1024L * 1024L;

  /** Worker listen port for the stream endpoint; {@code 0} binds an ephemeral port. */
  @Min(0)
  @Max(65535)
  private int port = DEFAULT_PORT;

  /** Largest accepted wire frame, bounded to {@code [1024B, WireFrame.MAX_FRAME_BYTES]}. */
  @NotNull
  private DataSize maxFrameSize = DataSize.ofMegabytes(8);

  /** Interval between keep-alive pings on an idle connection. */
  @NotNull
  private Duration keepAliveTime = Duration.ofSeconds(30);

  /** How long a keep-alive ping may stay unanswered before tearing down the connection. */
  @NotNull
  private Duration keepAliveTimeout = Duration.ofSeconds(10);

  /** Refresh interval for dynamic Worker discovery resolvers. */
  @NotNull
  private Duration discoveryRefresh = Duration.ofSeconds(30);

  /** Worker downlink linger window for batching decisions and sync frames; {@code 0ms} disables lingering. */
  @NotNull
  private Duration batchLinger = DEFAULT_BATCH_LINGER;

  /**
   * Optional ordered shared bearer tokens accepted in {@value #AUTH_HEADER}; clients send the first
   * entry while servers accept any entry for zero-downtime rotation.
   */
  @NotNull
  private List<String> authTokens = new ArrayList<>();

  /** Optional TLS / mTLS configuration. */
  @Valid
  @NotNull
  private Tls tls = new Tls();

  /** Returns the configured maximum frame size in bytes. */
  public int maxFrameBytes() {
    long bytes = maxFrameSize != null ? maxFrameSize.toBytes() : DEFAULT_MAX_FRAME_BYTES;
    return (int) Math.min(bytes, WireFrame.MAX_FRAME_BYTES);
  }

  /** Returns the configured keep-alive ping interval in milliseconds. */
  public long keepAliveTimeMillis() {
    return keepAliveTime != null ? keepAliveTime.toMillis() : 30_000L;
  }

  /** Returns the configured keep-alive acknowledgement timeout in milliseconds. */
  public long keepAliveTimeoutMillis() {
    return keepAliveTimeout != null ? keepAliveTimeout.toMillis() : 10_000L;
  }

  /** Returns the configured discovery refresh cadence in milliseconds. */
  public long discoveryRefreshMillis() {
    return discoveryRefresh != null ? discoveryRefresh.toMillis() : 30_000L;
  }

  /** Returns the configured Worker downlink batch linger duration in milliseconds. */
  public long batchLingerMillis() {
    return batchLinger != null ? batchLinger.toMillis() : DEFAULT_BATCH_LINGER.toMillis();
  }

  /** Returns the first trimmed auth token, or {@code null} when none is configured. */
  public @Nullable String primaryAuthToken() {
    if (authTokens == null || authTokens.isEmpty()) {
      return null;
    }
    String first = authTokens.get(0);
    return first == null || first.isBlank() ? null : first.trim();
  }

  /**
   * Returns whether {@code tokens} is non-null and contains no {@code null} or blank entries.
   *
   * @param tokens candidate auth token list, possibly {@code null}
   * @return {@code true} when every entry is non-null and non-blank
   */
  public static boolean areAuthTokensValid(@Nullable List<String> tokens) {
    if (tokens == null) {
      return false;
    }
    for (String token : tokens) {
      if (token == null || token.isBlank()) {
        return false;
      }
    }
    return true;
  }

  /**
   * Validates and normalizes {@code tokens} in a single pass without allocating a
   * {@link TransportProperties} instance.
   *
   * @param property property name included in the error message
   * @param tokens   candidate auth token list, possibly {@code null}
   * @return immutable list of trimmed tokens in declaration order
   * @throws IllegalStateException when {@code tokens} is {@code null} or contains blank entries
   */
  public static List<String> requireNormalizedAuthTokens(String property, @Nullable List<String> tokens) {
    if (tokens == null) {
      throw new IllegalStateException(property + " must not be null or contain blank entries");
    }
    if (tokens.isEmpty()) {
      return List.of();
    }
    List<String> normalized = new ArrayList<>(tokens.size());
    for (String token : tokens) {
      if (token == null || token.isBlank()) {
        throw new IllegalStateException(property + " must not be null or contain blank entries");
      }
      normalized.add(token.trim());
    }
    return List.copyOf(normalized);
  }

  /**
   * Returns whether {@code identities} is non-null and every entry is a valid SAN/CN identity
   * expression (delegating grammar validation to {@link ClientIdentityMatcher}).
   *
   * @param identities candidate identity allowlist, possibly {@code null}
   * @return {@code true} when every entry is valid
   */
  public static boolean areAllowedClientIdentitiesValid(@Nullable List<String> identities) {
    if (identities == null) {
      return false;
    }
    for (String identity : identities) {
      if (!ClientIdentityMatcher.isValidPattern(identity)) {
        return false;
      }
    }
    return true;
  }

  /**
   * Validates and normalizes {@code identities} in a single pass without allocating a
   * {@link TransportProperties} instance.
   *
   * @param property   property name included in the error message
   * @param identities candidate identity allowlist, possibly {@code null}
   * @return immutable list of trimmed identity entries in declaration order
   * @throws IllegalStateException when {@code identities} is {@code null} or contains invalid entries
   */
  public static List<String> requireNormalizedClientIdentities(String property, @Nullable List<String> identities) {
    if (identities == null) {
      throw new IllegalStateException(
        property + " must not be null, contain blank entries, or use invalid identity patterns"
      );
    }
    if (identities.isEmpty()) {
      return List.of();
    }
    List<String> normalized = new ArrayList<>(identities.size());
    for (String identity : identities) {
      if (!ClientIdentityMatcher.isValidPattern(identity)) {
        throw new IllegalStateException(
          property + " must not be null, contain blank entries, or use invalid identity patterns"
        );
      }
      normalized.add(identity.trim());
    }
    return List.copyOf(normalized);
  }

  /** Validates that {@link #maxFrameSize} lies in {@code [1024B, WireFrame.MAX_FRAME_BYTES]}. */
  @JsonIgnore
  @AssertTrue(message = "zeta.transport.max-frame-size must be between 1024B and 64MB")
  public boolean isMaxFrameSizeValid() {
    if (maxFrameSize == null) {
      return false;
    }
    long bytes = maxFrameSize.toBytes();
    return bytes >= MIN_FRAME_BYTES && bytes <= WireFrame.MAX_FRAME_BYTES;
  }

  /** Validates that {@link #keepAliveTime} is at least 10 seconds. */
  @JsonIgnore
  @AssertTrue(message = "zeta.transport.keep-alive-time must be >= 10s")
  public boolean isKeepAliveTimeValid() {
    if (keepAliveTime == null) {
      return false;
    }
    try {
      return keepAliveTime.toMillis() >= MIN_KEEP_ALIVE_MS;
    } catch (ArithmeticException e) {
      return false;
    }
  }

  /** Validates that {@link #keepAliveTimeout} is at least 10 milliseconds. */
  @JsonIgnore
  @AssertTrue(message = "zeta.transport.keep-alive-timeout must be >= 10ms")
  public boolean isKeepAliveTimeoutValid() {
    if (keepAliveTimeout == null) {
      return false;
    }
    try {
      return keepAliveTimeout.toMillis() >= MIN_KEEP_ALIVE_TIMEOUT_MS;
    } catch (ArithmeticException e) {
      return false;
    }
  }

  /** Validates that {@link #discoveryRefresh} is at least 1 millisecond. */
  @JsonIgnore
  @AssertTrue(message = "zeta.transport.discovery-refresh must be >= 1ms")
  public boolean isDiscoveryRefreshValid() {
    if (discoveryRefresh == null) {
      return false;
    }
    try {
      return discoveryRefresh.toMillis() >= 1L;
    } catch (ArithmeticException e) {
      return false;
    }
  }

  /** Validates that {@link #batchLinger} lies in {@code [0ms, 100ms]}. */
  @JsonIgnore
  @AssertTrue(message = "zeta.transport.batch-linger must be between 0ms and 100ms")
  public boolean isBatchLingerValid() {
    if (batchLinger == null || batchLinger.isNegative()) {
      return false;
    }
    return batchLinger.compareTo(Duration.ofMillis(MAX_BATCH_LINGER_MS)) <= 0;
  }

  /** Validates that {@link #authTokens} is non-null and contains no {@code null} or blank entries. */
  @JsonIgnore
  @AssertTrue(message = "zeta.transport.auth-tokens must not be null or contain blank entries")
  public boolean isAuthTokensValid() {
    return areAuthTokensValid(authTokens);
  }

  /** TLS and optional mTLS certificate paths or Spring Boot SSL bundle name for direct streams. */
  @Getter
  @Setter
  public static class Tls {

    /** Whether TLS is enabled on the transport listener and client channels. */
    private boolean enabled = false;

    /** Whether to watch direct PEM files and reload TLS credentials when contents change. */
    private boolean reload = true;

    /** Optional Spring Boot {@code SslBundles} bundle name (mutually exclusive with PEM paths). */
    @NotNull
    private String bundle = "";

    /** Path to PEM-encoded certificate chain (required on server; optional client identity for mTLS). */
    @NotNull
    private String certChain = "";

    /** Path to PEM-encoded private key matching {@link #certChain}. */
    @NotNull
    private String privateKey = "";

    /** Optional path to PEM-encoded CA certificate bundle used to verify peer certificates. */
    @NotNull
    private String trustCert = "";

    /**
     * Optional client certificate SAN/CN identity allowlist enforced on the Worker after mTLS
     * handshake verification.
     */
    @NotNull
    private List<String> allowedClientIdentities = new ArrayList<>();

    /** Validates that {@link #allowedClientIdentities} is non-null and contains only valid patterns. */
    @JsonIgnore
    @AssertTrue(
      message = "zeta.transport.tls.allowed-client-identities must not be null, contain blank entries, or use invalid identity patterns"
    )
    public boolean isAllowedClientIdentitiesValid() {
      return areAllowedClientIdentitiesValid(allowedClientIdentities);
    }

    /** Validates that {@link #certChain} and {@link #privateKey} are either both blank or both set. */
    @JsonIgnore
    @AssertTrue(
      message = "zeta.transport.tls.cert-chain and zeta.transport.tls.private-key must both be set or both blank"
    )
    public boolean isKeyPairConsistent() {
      return StringUtils.hasText(certChain) == StringUtils.hasText(privateKey);
    }

    /** Validates that {@link #bundle} is not combined with {@link #certChain}, {@link #privateKey}, or {@link #trustCert}. */
    @JsonIgnore
    @AssertTrue(message = "zeta.transport.tls.bundle cannot be combined with cert-chain, private-key, or trust-cert")
    public boolean isTlsSourceExclusive() {
      if (!StringUtils.hasText(bundle)) {
        return true;
      }
      return !StringUtils.hasText(certChain) && !StringUtils.hasText(privateKey) && !StringUtils.hasText(trustCert);
    }
  }
}
