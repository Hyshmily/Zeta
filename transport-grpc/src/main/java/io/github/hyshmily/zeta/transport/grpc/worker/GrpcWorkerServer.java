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
package io.github.hyshmily.zeta.transport.grpc.worker;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.transport.ClientIdentityMatcher;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.ReloadableTls;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.ssl.SslBundles;

/**
 * The Worker's stream endpoint: accepts App uplinks and downlinks, dispatches inbound frames by
 * plane, and fans decisions out to the sessions of each configured tenant.
 *
 * <p>A frame's tag is its plane ({@code report}, {@code sync}, {@code decision},
 * {@code heartbeat}, {@code hot_snapshot}), not an address: the App opens one connection per Worker,
 * so the connection is
 * the destination and no routing key is emulated on top of it.
 *
 * <p><b>Both directions are tenant-gated before a payload is read.</b> Each call names its tenant and
 * instance id in the call metadata, which {@link TenantGate} checks in {@code startCall} — the one
 * instant before any message is granted and deframed. An App naming an unknown tenant or wrong token
 * therefore costs one rejected header block, not a prefetch window of {@code max-frame-size} frames.
 *
 * <p>An inbound handler runs on the gRPC stream thread and must be non-blocking; a handler
 * exception is logged and the frame discarded, because a poison frame must not close a stream that
 * also carries every other key's traffic.
 *
 * <p><b>Inbound is pulled in a bounded batch.</b> Automatic inbound flow control is disabled and
 * {@link #UPLINK_PREFETCH} messages are requested up front, with {@link #UPLINK_REFILL} more after
 * every {@link #UPLINK_REFILL} consumed. The prefetch is deliberately small: gRPC deframes each
 * granted message before the handler runs, so the in-flight bound is the prefetch count times
 * {@code max-frame-size}, not the HTTP/2 window. At four frames even an 8 MiB frame cap
 * holds at most 32 MiB of undelivered work per session, while a stream of tiny sync frames pays one
 * flow-control hand-off per two messages instead of one per frame.
 *
 * <p><b>Keep-alive is answered, not just sent.</b> The endpoint pings an idle peer so a half-open
 * connection left by a network partition is torn down instead of silently dropping decisions, and
 * it permits client pings at {@link TransportTuning#permitKeepAliveMillis()} so the ping limiter
 * cannot answer an App's own keep-alive with {@code GOAWAY too_many_pings}.
 */
@Internal
@Slf4j
public final class GrpcWorkerServer implements AutoCloseable {

  /**
   * Bounds for the pool that drains a slow session's backlog and fan-out shard/batch limits. A
   * drain blocks on the peer's flow control, so it must not run on the pool that dispatches inbound
   * frames, and it needs only as many threads as there are sessions that can be behind at once.
   */
  private static final long POOL_SHUTDOWN_TIMEOUT_SECONDS = 2L;
  private static final long FANOUT_DRAIN_TIMEOUT_MS = 1_000L;
  private static final int MAX_FANOUT_BATCH_BYTES = 64 * 1024;
  private static final int DRAIN_THREADS_MAX = 16;
  private static final int MAX_FANOUT_SHARDS = 16;
  private static final int DRAIN_THREADS_MIN = 2;

  /**
   * Messages requested before the first handler runs. Four keeps the worst-case deframed queue at
   * four frames while still halving the flow-control cost: one {@code request} per two frames, not
   * one per frame.
   */
  private static final int UPLINK_PREFETCH = 4;

  /**
   * Messages requested after each pair consumed: half the window, so the deframer already holds the
   * next two frames while the handler processes the current one instead of running dry at every
   * window boundary. The outstanding count never exceeds {@link #UPLINK_PREFETCH}, so the in-flight
   * bound is still four frames.
   */
  private static final int UPLINK_REFILL = 2;

  private static final Status SHUTTING_DOWN = Status.UNAVAILABLE.withDescription("worker is shutting down");
  private static final Status CLIENT_CERT_REQUIRED = Status.UNAUTHENTICATED.withDescription(
    "mTLS client certificate required"
  );
  private static final String CLIENT_IDENTITY_REQUIRES_MTLS =
    "allowed-client-identities requires mTLS (configure zeta.transport.tls.trust-cert or an SSL bundle truststore)";

  /** One handler per plane tag, indexed by the tag itself; registered before {@link #start()}. */
  @SuppressWarnings("unchecked")
  private final BiConsumer<String, WireFrame>[] handlers = new BiConsumer[WireFrame.TAG_COUNT];

  /** Configured tenants keyed by exact {@code zeta.app-name}; immutable after construction. */
  private final Map<String, TenantEndpoint> tenants;

  /** Cached endpoint when exactly one tenant is configured, or {@code null} in multi-tenant mode. */
  private final @Nullable TenantEndpoint soleTenant;

  /**
   * Admission and termination of the live uplinks, under one lock: {@link #close()} must be able to
   * end a stream whose peer never closes its own half (a partitioned or stalled App would otherwise
   * hold the server open for the whole termination grace), and a stream admitted into that sweep
   * would be closed by nobody and stall the termination anyway.
   */
  private final Object uplinkLock = new Object();

  /** The live uplinks, guarded by {@link #uplinkLock} so the close sweep sees a stable set. */
  @GuardedBy("uplinkLock")
  private final Set<UplinkCall> uplinks = new HashSet<>();

  /** Set by the close sweep: every later uplink is refused before it is granted any inbound frame. */
  @GuardedBy("uplinkLock")
  private boolean uplinksClosed;

  /** Serializes {@link #start()} and {@link #close()}, so one call cannot publish a closed server. */
  private final ReentrantLock lifecycleLock = new ReentrantLock();

  private final TransportTuning tuning;
  private final boolean ownsCallExecutor;
  private final boolean ownsDrainExecutor;
  private final @Nullable ReloadableTls reloadableTls;
  private final Supplier<ServerBuilder<?>> serverBuilderFactory;

  /** Set by {@link #close()} before tearing down the server so {@link #start()} refuses a closed endpoint. */
  @GuardedBy("lifecycleLock")
  private boolean closed;

  /** Set by {@link #stopAccepting()} so a later {@link #start()} cannot re-open the admission gate. */
  @GuardedBy("lifecycleLock")
  private boolean acceptStopped;

  /**
   * Set by {@link #stopAccepting()}. An inbound frame that arrives afterwards is dropped: the planes
   * it feeds are stopping in the phases that follow, so a promote or abort it produced would be
   * submitted to a dispatcher that is already draining.
   */
  private volatile boolean accepting;

  private volatile @Nullable Server server;

  /**
   * The port this endpoint bound, kept after the server stops listening: a graceful shutdown
   * terminates {@link Server} as soon as its last call completes, and {@code getPort()} throws on a
   * terminated server even though the address a caller needs has not changed.
   */
  private volatile int boundPort = -1;

  private volatile @Nullable ExecutorService callExecutor;
  private volatile @Nullable ExecutorService drainExecutor;
  private volatile @Nullable ExecutorService fanoutExecutor;

  /** Produces the frame every new session receives first for its tenant, or {@code null} for none. */
  private volatile @Nullable Function<String, WireFrame> greeting;

  /** Runs once per downlink that became a live session, with its tenant and a session-bound sender. */
  private volatile @Nullable BiConsumer<String, FrameSender> sessionOpened;

  /**
   * Creates a single-tenant server that rejects a handshake for any other app name.
   *
   * @param port    the TCP port to bind, {@code 0} for an ephemeral port
   * @param tuning  the resolved stream tuning
   * @param appName the tenant this Worker serves; never blank
   */
  public GrpcWorkerServer(int port, TransportTuning tuning, String appName) {
    this(port, tuning, appName, List.of(), null, null);
  }

  /**
   * Creates a single-tenant server with optional shared-token authentication and native TLS/mTLS.
   *
   * @param port       the TCP port to bind, {@code 0} for an ephemeral port
   * @param tuning     the resolved stream tuning
   * @param appName    the tenant this Worker serves; never blank
   * @param authTokens accepted {@code x-zeta-auth} tokens; empty disables token verification
   * @param tls        optional TLS/mTLS settings; plaintext when {@code null} or disabled
   */
  public GrpcWorkerServer(
    int port,
    TransportTuning tuning,
    String appName,
    List<String> authTokens,
    TransportProperties.@Nullable Tls tls
  ) {
    this(port, tuning, appName, authTokens, tls, null);
  }

  /**
   * Creates a single-tenant server with optional shared-token authentication and reloadable
   * TLS/mTLS backed by direct PEM files or a Spring Boot {@link SslBundles} entry.
   *
   * @param port       the TCP port to bind, {@code 0} for an ephemeral port
   * @param tuning     the resolved stream tuning
   * @param appName    the tenant this Worker serves; never blank
   * @param authTokens accepted {@code x-zeta-auth} tokens; empty disables token verification
   * @param tls        optional TLS/mTLS settings; plaintext when {@code null} or disabled
   * @param sslBundles optional Spring Boot SSL bundle registry when {@code tls.bundle} is set
   */
  public GrpcWorkerServer(
    int port,
    TransportTuning tuning,
    String appName,
    List<String> authTokens,
    TransportProperties.@Nullable Tls tls,
    @Nullable SslBundles sslBundles
  ) {
    this(port, tuning, tls, sslBundles, singleTenantMap(appName, authTokens));
  }

  /**
   * Creates a multi-tenant server serving every tenant in {@code tenantAccess}, each with its own
   * accepted {@code x-zeta-auth} tokens, mTLS client identity allowlist, and isolated
   * {@link SessionRegistry}.
   *
   * @param port         the TCP port to bind, {@code 0} for an ephemeral port
   * @param tuning       the resolved stream tuning
   * @param tls          optional TLS/mTLS settings; plaintext when {@code null} or disabled
   * @param sslBundles   optional Spring Boot SSL bundle registry when {@code tls.bundle} is set
   * @param tenantAccess non-empty map from non-blank tenant name to credential policy
   * @throws IllegalStateException when any tenant sets {@code allowedClientIdentities} without mTLS
   */
  public GrpcWorkerServer(
    int port,
    TransportTuning tuning,
    TransportProperties.@Nullable Tls tls,
    @Nullable SslBundles sslBundles,
    Map<String, TenantAccess> tenantAccess
  ) {
    this(tuning, buildTenants(tenantAccess, tuning), tls, sslBundles, port);
  }

  private GrpcWorkerServer(
    TransportTuning tuning,
    Map<String, TenantEndpoint> tenants,
    TransportProperties.@Nullable Tls tls,
    @Nullable SslBundles sslBundles,
    int port
  ) {
    this(tuning, tenants, openServerTls(tenants, tls, sslBundles), port);
  }

  private GrpcWorkerServer(
    TransportTuning tuning,
    Map<String, TenantEndpoint> tenants,
    @Nullable ReloadableTls reloadableTls,
    int port
  ) {
    this(tuning, tenants, serverBuilderFactory(port, reloadableTls), null, null, reloadableTls);
  }

  /**
   * Creates a single-tenant server over an alternate gRPC server builder and executors.
   *
   * @param tuning               the resolved stream tuning
   * @param appName              the tenant this Worker serves; never blank
   * @param serverBuilderFactory builds the gRPC server for one {@link #start()}
   * @param callExecutor         caller-owned callback executor, or {@code null} to own one
   * @param drainExecutor        caller-owned drain executor, or {@code null} to own one
   */
  GrpcWorkerServer(
    TransportTuning tuning,
    String appName,
    Supplier<ServerBuilder<?>> serverBuilderFactory,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor
  ) {
    this(tuning, appName, serverBuilderFactory, callExecutor, drainExecutor, List.of());
  }

  /**
   * Creates a single-tenant server over an alternate gRPC server builder, executors, and accepted
   * auth tokens.
   */
  GrpcWorkerServer(
    TransportTuning tuning,
    String appName,
    Supplier<ServerBuilder<?>> serverBuilderFactory,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor,
    List<String> authTokens
  ) {
    this(tuning, serverBuilderFactory, callExecutor, drainExecutor, singleTenantMap(appName, authTokens));
  }

  /**
   * Creates a multi-tenant server with identity allowlists over an alternate gRPC server builder
   * and executors.
   */
  GrpcWorkerServer(
    TransportTuning tuning,
    Supplier<ServerBuilder<?>> serverBuilderFactory,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor,
    Map<String, TenantAccess> tenantAccess
  ) {
    this(tuning, buildTenants(tenantAccess, tuning), serverBuilderFactory, callExecutor, drainExecutor, null);
  }

  private GrpcWorkerServer(
    TransportTuning tuning,
    Map<String, TenantEndpoint> tenants,
    Supplier<ServerBuilder<?>> serverBuilderFactory,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor,
    @Nullable ReloadableTls reloadableTls
  ) {
    if (reloadableTls == null && hasClientIdentityPolicy(tenants)) {
      throw new IllegalStateException(CLIENT_IDENTITY_REQUIRES_MTLS);
    }
    this.tuning = tuning;
    this.tenants = tenants;
    this.soleTenant = tenants.size() == 1 ? tenants.values().iterator().next() : null;
    this.reloadableTls = reloadableTls;
    this.ownsCallExecutor = callExecutor == null;
    this.ownsDrainExecutor = drainExecutor == null;
    this.serverBuilderFactory = serverBuilderFactory;
    this.callExecutor = callExecutor;
    this.drainExecutor = drainExecutor;
  }

  private static Map<String, TenantAccess> singleTenantMap(String appName, List<String> authTokens) {
    if (appName == null || appName.isBlank()) {
      throw new IllegalArgumentException("appName must not be blank");
    }
    return Map.of(appName, new TenantAccess(authTokens, List.of()));
  }

  private static Map<String, TenantEndpoint> buildTenants(
    Map<String, TenantAccess> tenantAccess,
    TransportTuning tuning
  ) {
    if (tenantAccess == null || tenantAccess.isEmpty()) {
      throw new IllegalArgumentException("tenantAccess must not be empty");
    }
    int shards = defaultFanoutShards();
    int maxBatchBytes = Math.min(MAX_FANOUT_BATCH_BYTES, tuning.maxInboundMessageBytes());
    Map<String, TenantEndpoint> built = new HashMap<>(tenantAccess.size());
    for (Map.Entry<String, TenantAccess> entry : tenantAccess.entrySet()) {
      String tenant = entry.getKey();
      TenantAccess access = entry.getValue();
      if (tenant == null || tenant.isBlank()) {
        throw new IllegalArgumentException("tenant appName must not be blank");
      }
      Objects.requireNonNull(access, () -> "tenantAccess must not be null for tenant '" + tenant + "'");
      built.put(
        tenant,
        new TenantEndpoint(access.authTokens(), access.allowedClientIdentities(), shards, maxBatchBytes)
      );
    }
    return Map.copyOf(built);
  }

  private static @Nullable ReloadableTls openServerTls(
    Map<String, TenantEndpoint> tenants,
    TransportProperties.@Nullable Tls tls,
    @Nullable SslBundles sslBundles
  ) {
    boolean policyConfigured = hasClientIdentityPolicy(tenants);
    if (tls == null || !tls.isEnabled()) {
      if (policyConfigured) {
        throw new IllegalStateException(CLIENT_IDENTITY_REQUIRES_MTLS);
      }
      return null;
    }
    ReloadableTls reloadable = ReloadableTls.forServer(tls, sslBundles);
    if (policyConfigured && !reloadable.requiresClientAuth()) {
      reloadable.close();
      throw new IllegalStateException(CLIENT_IDENTITY_REQUIRES_MTLS);
    }
    return reloadable;
  }

  private static boolean hasClientIdentityPolicy(Map<String, TenantEndpoint> tenants) {
    for (TenantEndpoint endpoint : tenants.values()) {
      if (!endpoint.clientIdentityMatcher().isEmpty()) {
        return true;
      }
    }
    return false;
  }

  private static int defaultFanoutShards() {
    return Integer.highestOneBit(Math.max(2, Math.min(MAX_FANOUT_SHARDS, Runtime.getRuntime().availableProcessors())));
  }

  private static Supplier<ServerBuilder<?>> serverBuilderFactory(int port, @Nullable ReloadableTls tls) {
    if (tls == null) {
      return () -> NettyServerBuilder.forPort(port);
    }
    return () -> NettyServerBuilder.forPort(port).sslContext(tls.sslContext());
  }

  private static List<byte[]> encodeTokens(List<String> validatedTokens) {
    if (validatedTokens.isEmpty()) {
      return List.of();
    }
    List<byte[]> encoded = new ArrayList<>(validatedTokens.size());
    for (String token : validatedTokens) {
      encoded.add(token.getBytes(StandardCharsets.UTF_8));
    }
    return List.copyOf(encoded);
  }

  private static List<byte[]> normalizeTokens(@Nullable List<String> tokens) {
    return encodeTokens(TransportProperties.requireNormalizedAuthTokens("zeta.transport.auth-tokens", tokens));
  }

  /** Returns the immutable set of configured tenant names. */
  public Set<String> tenants() {
    return tenants.keySet();
  }

  /** Returns whether this server requires trusted mTLS client certificates on new handshakes. */
  public boolean requiresClientAuth() {
    return reloadableTls != null && reloadableTls.requiresClientAuth();
  }

  /** Atomically replaces the sole tenant's accepted {@code x-zeta-auth} tokens without closing live streams. */
  public void updateAuthTokens(List<String> tokens) {
    requireSoleTenant().updateAuthTokens(tokens);
  }

  /** Atomically replaces one tenant's accepted {@code x-zeta-auth} tokens without closing live streams. */
  public void updateAuthTokens(String tenant, List<String> tokens) {
    requireTenant(tenant).updateAuthTokens(tokens);
  }

  /**
   * Atomically replaces the sole tenant's mTLS client certificate identity allowlist without
   * closing live streams.
   *
   * @throws IllegalStateException when {@code identities} is invalid or non-empty without mTLS
   */
  public void updateAllowedClientIdentities(List<String> identities) {
    updateAllowedClientIdentities(requireSoleTenant(), identities);
  }

  /**
   * Atomically replaces one tenant's mTLS client certificate identity allowlist without closing live
   * streams.
   *
   * @throws IllegalStateException when {@code identities} is invalid or non-empty without mTLS
   */
  public void updateAllowedClientIdentities(String tenant, List<String> identities) {
    updateAllowedClientIdentities(requireTenant(tenant), identities);
  }

  private void updateAllowedClientIdentities(TenantEndpoint endpoint, List<String> identities) {
    List<String> normalized = TransportProperties.requireNormalizedClientIdentities(
      "zeta.transport.tls.allowed-client-identities",
      identities
    );
    if (!normalized.isEmpty() && !requiresClientAuth()) {
      throw new IllegalStateException(CLIENT_IDENTITY_REQUIRES_MTLS);
    }
    endpoint.updateAllowedClientIdentities(normalized);
  }

  /**
   * Verifies a candidate bearer token against the sole tenant in constant time. Returns {@code true}
   * when token authentication is disabled for that tenant.
   */
  public boolean verifyAuthToken(@Nullable String token) {
    return requireSoleTenant().verifyAuthToken(token);
  }

  /**
   * Verifies a candidate bearer token against one tenant in constant time. Returns {@code true} when
   * token authentication is disabled for that tenant.
   */
  public boolean verifyAuthToken(String tenant, @Nullable String token) {
    return requireTenant(tenant).verifyAuthToken(token);
  }

  /**
   * Verifies a client certificate against the sole tenant's identity allowlist. Returns
   * {@code true} when no allowlist is configured for that tenant.
   */
  public boolean verifyClientCertificate(@Nullable X509Certificate certificate) {
    return requireSoleTenant().verifyClientCertificate(certificate);
  }

  /**
   * Verifies a client certificate against one tenant's identity allowlist. Returns {@code true}
   * when no allowlist is configured for that tenant.
   */
  public boolean verifyClientCertificate(String tenant, @Nullable X509Certificate certificate) {
    return requireTenant(tenant).verifyClientCertificate(certificate);
  }

  /**
   * Returns the calling RPC's validated tenant name from gRPC call metadata, if any.
   *
   * @return the peer tenant name, or {@code null} when the call carries none
   */
  public @Nullable String currentPeerAppName() {
    return TransportMethods.PEER_APP_NAME.get();
  }

  /**
   * Returns the calling uplink's validated peer instance id from gRPC call metadata, if any.
   *
   * <p>Exposed here so callers outside this package do not need to touch {@code io.grpc.Context}.
   *
   * @return the peer instance id, or {@code null} when the call carries none
   */
  public @Nullable String currentPeerInstanceId() {
    return TransportMethods.PEER_INSTANCE_ID.get();
  }

  /**
   * Registers the single-tenant handler of one inbound plane. Register before {@link #start()}.
   *
   * @param tag     the plane tag the handler consumes
   * @param handler the non-blocking handler
   * @return this server, for chaining
   */
  public GrpcWorkerServer on(WireFrame.Tag tag, Consumer<WireFrame> handler) {
    Objects.requireNonNull(handler, "handler must not be null");
    return on(tag, (tenant, frame) -> handler.accept(frame));
  }

  /**
   * Registers the tenant-aware handler of one inbound plane. Register before {@link #start()}: the
   * handlers are plain array slots published to the call threads by the server start.
   *
   * @param tag     the plane tag the handler consumes
   * @param handler the non-blocking handler receiving {@code (tenant, frame)}
   * @return this server, for chaining
   */
  public GrpcWorkerServer on(WireFrame.Tag tag, BiConsumer<String, WireFrame> handler) {
    Objects.requireNonNull(tag, "tag must not be null");
    Objects.requireNonNull(handler, "handler must not be null");
    lifecycleLock.lock();
    try {
      if (server != null || closed) {
        throw new IllegalStateException("register plane handlers before start()");
      }
      if (handlers[tag.code()] != null) {
        throw new IllegalStateException("a handler is already registered for tag " + tag);
      }
      handlers[tag.code()] = handler;
    } finally {
      lifecycleLock.unlock();
    }
    return this;
  }

  /**
   * Registers what a session that opens receives, and the callback that runs right after it.
   *
   * <p>Register before {@link #start()}: the hook runs on the gRPC callback thread and must not
   * block.
   *
   * @param greeting the frame every new session receives first, or {@code null} for none
   * @param hook     the callback receiving a sender bound to the session, or {@code null}
   * @return this server, for chaining
   */
  public GrpcWorkerServer onSessionOpened(
    @Nullable Supplier<WireFrame> greeting,
    @Nullable Consumer<FrameSender> hook
  ) {
    return onSessionOpened(
      greeting == null ? null : ignored -> greeting.get(),
      hook == null ? null : (ignored, sender) -> hook.accept(sender)
    );
  }

  /**
   * Registers tenant-aware session-open hooks. The greeting is queued before the session becomes
   * reachable so no live decision can overtake it; the hook runs once the session is visible.
   *
   * <p>Register before {@link #start()}: the hook runs on the gRPC callback thread and must not
   * block.
   *
   * @param greeting produces the frame each new session receives first for its tenant, or {@code null}
   * @param hook     the callback receiving {@code (tenant, sessionSender)}, or {@code null}
   * @return this server, for chaining
   */
  public GrpcWorkerServer onSessionOpened(
    @Nullable Function<String, WireFrame> greeting,
    @Nullable BiConsumer<String, FrameSender> hook
  ) {
    lifecycleLock.lock();
    try {
      if (server != null || closed) {
        throw new IllegalStateException("register session hooks before start()");
      }
      this.greeting = greeting;
      this.sessionOpened = hook;
    } finally {
      lifecycleLock.unlock();
    }
    return this;
  }

  /**
   * Binds the port and starts accepting streams. Idempotent, and throws instead of leaking a second
   * server when the port cannot be bound.
   *
   * @throws IOException when the port cannot be bound
   */
  public void start() throws IOException {
    lifecycleLock.lock();
    try {
      if (closed) {
        throw new IllegalStateException("Worker stream endpoint is closed");
      }
      if (server != null) {
        return;
      }
      // gRPC's default application executor is one shared unbounded cached pool for every channel
      // and server in the JVM. Under a report burst that pool grows a thread per concurrent
      // callback; a Worker with hundreds of App sessions would pay the context switches, not the
      // detection work.
      int threads = Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
      ExecutorService existingCalls = callExecutor;
      ExecutorService calls =
        existingCalls != null
          ? existingCalls
          : Executors.newFixedThreadPool(threads, new ZetaThreadFactory("zeta-grpc-worker"));
      // A session's backlog drain blocks on that peer's flow control, so it uses its own pool
      // instead of occupying callback threads needed by other sessions' reports (design decisions:
      // transport).
      ExecutorService existingDrains = drainExecutor;
      ExecutorService drains =
        existingDrains != null
          ? existingDrains
          : Executors.newFixedThreadPool(
              Math.min(DRAIN_THREADS_MAX, Math.max(DRAIN_THREADS_MIN, threads / 2)),
              new ZetaThreadFactory("zeta-grpc-drain")
            );
      ExecutorService fanout = Executors.newFixedThreadPool(
        defaultFanoutShards(),
        new ZetaThreadFactory("zeta-grpc-fanout")
      );

      Server bound = null;
      // Published before the server can dispatch a callback: close() releases exactly what these
      // fields name, so a callback must never observe a started server with no executor.
      callExecutor = calls;
      drainExecutor = drains;
      fanoutExecutor = fanout;
      for (TenantEndpoint endpoint : tenants.values()) {
        endpoint.sessions.attachFanoutExecutor(fanout);
      }
      accepting = !acceptStopped;
      try {
        ServerBuilder<?> builder = serverBuilderFactory.get();
        builder.executor(calls).maxInboundMessageSize(tuning.maxInboundMessageBytes());
        if (builder instanceof NettyServerBuilder netty) {
          netty
            .flowControlWindow(tuning.flowControlWindowBytes())
            .keepAliveTime(tuning.keepAliveMillis(), TimeUnit.MILLISECONDS)
            .keepAliveTimeout(tuning.keepAliveTimeoutMillis(), TimeUnit.MILLISECONDS)
            .permitKeepAliveTime(tuning.permitKeepAliveMillis(), TimeUnit.MILLISECONDS)
            .permitKeepAliveWithoutCalls(tuning.keepAliveWithoutCalls());
        }
        bound = builder.addService(service()).build().start();
        if (reloadableTls != null) {
          reloadableTls.start();
        }
        server = bound;
        boundPort = bound.getPort();
      } catch (Throwable e) {
        if (bound != null) {
          bound.shutdownNow();
        }
        server = null;
        boundPort = -1;
        // A bind or TLS-watcher start failure leaves no active server, so shut down owned pools
        // and clear state so the endpoint does not look accepting or half-built to the next start().
        if (ownsCallExecutor) {
          calls.shutdownNow();
          callExecutor = null;
        }
        if (ownsDrainExecutor) {
          drains.shutdownNow();
          drainExecutor = null;
        }
        fanout.shutdownNow();
        fanoutExecutor = null;
        accepting = false;
        throw e;
      }

      log.info("Worker stream endpoint listening on {} (tenants={})", boundPort, tenants.keySet());
    } finally {
      lifecycleLock.unlock();
    }
  }

  /** Returns the bound port, or {@code -1} before {@link #start()}. */
  public int port() {
    return boundPort;
  }

  /** Offers one frame to every session of the sole tenant. */
  public int broadcast(WireFrame frame) {
    return requireSoleTenant().sessions.broadcast(frame);
  }

  /** Offers one frame to every session of the sole tenant except one instance. */
  public int broadcast(WireFrame frame, @Nullable String excludeInstanceId) {
    return requireSoleTenant().sessions.broadcast(frame, excludeInstanceId);
  }

  /** Offers one frame to every session of the given tenant. */
  public int broadcast(String tenant, WireFrame frame) {
    return requireTenant(tenant).sessions.broadcast(frame);
  }

  /** Offers one frame to every session of the given tenant except one instance. */
  public int broadcast(String tenant, WireFrame frame, @Nullable String excludeInstanceId) {
    return requireTenant(tenant).sessions.broadcast(frame, excludeInstanceId);
  }

  /** Returns the session index of the sole tenant, for wiring and observability. */
  public SessionRegistry sessions() {
    return requireSoleTenant().sessions;
  }

  /** Returns the session index of the given tenant, for wiring and observability. */
  public SessionRegistry sessions(String tenant) {
    return requireTenant(tenant).sessions;
  }

  private TenantEndpoint requireTenant(String tenant) {
    TenantEndpoint endpoint = tenants.get(tenant);
    if (endpoint == null) {
      throw new IllegalArgumentException("Unknown tenant: " + tenant);
    }
    return endpoint;
  }

  private TenantEndpoint requireSoleTenant() {
    if (soleTenant == null) {
      throw new IllegalStateException("Expected exactly 1 tenant for single-tenant operation, got " + tenants.size());
    }
    return soleTenant;
  }

  /**
   * Stops accepting new streams and stops dispatching inbound frames, while every established
   * downlink keeps running.
   *
   * <p>This is the first half of a coordinated shutdown: the port stops admitting Apps, but the
   * live downlinks stay writable so the planes behind this endpoint — the cool-down wheels and the
   * decision drain — can still deliver their remaining decisions to a connected peer. Inbound traffic
   * is cut here as well, because the ingest path feeds exactly those planes: an uplink that keeps
   * delivering reports during the drain would promote keys whose HOT is then dropped, and abort the
   * promotion into a registry the shutdown already left.
   *
   * <p>Completing the sessions belongs to {@link #close()}, which runs after those planes have
   * drained (design decisions: worker pipeline). The uplink admission flag is flipped under the
   * uplink lock so a stream that is entering {@code uplink()} right now either observes it or is
   * already registered for the close sweep.
   *
   * <p>Idempotent, and safe before {@link #start()}.
   */
  public void stopAccepting() {
    Server current;
    lifecycleLock.lock();
    try {
      acceptStopped = true;
      current = server;
    } finally {
      lifecycleLock.unlock();
    }
    synchronized (uplinkLock) {
      accepting = false;
    }
    if (current != null) {
      current.shutdown();
    }
  }

  /**
   * Stops accepting new streams, completes every live session and every live uplink, and waits
   * briefly for the server to terminate. All tenant registries drain within one shared
   * {@link #FANOUT_DRAIN_TIMEOUT_MS} deadline.
   */
  @Override
  public void close() {
    Server current;
    ExecutorService calls;
    ExecutorService drains;
    ExecutorService fanout;
    lifecycleLock.lock();
    try {
      if (closed) {
        return;
      }
      closed = true;
      accepting = false;
      current = server;
      calls = callExecutor;
      drains = drainExecutor;
      fanout = fanoutExecutor;
      server = null;
      callExecutor = null;
      drainExecutor = null;
      fanoutExecutor = null;
    } finally {
      lifecycleLock.unlock();
    }
    if (current != null) {
      current.shutdown();
    }

    long drainDeadline = TimeSource.monotonicMillis() + FANOUT_DRAIN_TIMEOUT_MS;
    for (TenantEndpoint endpoint : tenants.values()) {
      long remaining = drainDeadline - TimeSource.monotonicMillis();
      if (remaining > 0L) {
        endpoint.sessions.drainPending(remaining);
      }
    }
    for (TenantEndpoint endpoint : tenants.values()) {
      endpoint.sessions.closeAll();
    }
    closeUplinks();
    boolean interrupted = false;
    if (current != null) {
      try {
        if (!current.awaitTermination(5, TimeUnit.SECONDS)) {
          current.shutdownNow();
        }
      } catch (InterruptedException e) {
        current.shutdownNow();
        interrupted = true;
      }
    }

    interrupted |= shutdown(fanout);
    if (ownsCallExecutor) {
      interrupted |= shutdown(calls);
    }
    if (ownsDrainExecutor) {
      interrupted |= shutdown(drains);
    }
    if (reloadableTls != null) {
      reloadableTls.close();
    }
    // Restored only after both waits: re-asserting it here would make the executor wait throw
    // immediately and leave the pool to its own termination timeout.
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Ends every live uplink.
   *
   * <p>Completing the downlinks is not enough: the peer closes the uplink when it observes that, but
   * an App behind a partition or frozen mid-callback never observes anything, and the server then
   * waits out its whole termination grace before forcing the stream down. Closing the inbound half
   * here is what makes the wait proportional to the streams that can actually finish.
   *
   * <p>The sweep closes the door before it takes the snapshot, so no stream is registered after it
   * and left to nobody. Each call is ended exactly once: {@link UplinkCall#finished} is the single
   * gate between this sweep and the stream's own terminal callback, which gRPC may run concurrently
   * on its callback thread — a {@code ServerCallStreamObserver} is not thread-safe, and
   * {@code onError} beside {@code onCompleted} is a protocol violation, not a harmless race.
   */
  private void closeUplinks() {
    List<UplinkCall> live;
    synchronized (uplinkLock) {
      uplinksClosed = true;
      live = List.copyOf(uplinks);
      uplinks.clear();
    }
    for (UplinkCall handle : live) {
      handle.fail();
    }
  }

  /**
   * Stops one pool and waits briefly for its threads.
   *
   * @return {@code true} when the wait was interrupted
   */
  private static boolean shutdown(@Nullable ExecutorService executor) {
    if (executor == null) {
      return false;
    }
    executor.shutdown();
    try {
      if (!executor.awaitTermination(POOL_SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    } catch (InterruptedException e) {
      executor.shutdownNow();
      return true;
    }
    return false;
  }

  private ServerServiceDefinition service() {
    ServerServiceDefinition service = ServerServiceDefinition.builder(TransportMethods.SERVICE)
      .addMethod(TransportMethods.UPLINK, ServerCalls.asyncClientStreamingCall(this::uplink))
      .addMethod(TransportMethods.DOWNLINK, ServerCalls.asyncServerStreamingCall(this::downlink))
      .build();
    return ServerInterceptors.intercept(service, new TenantGate(tenants));
  }

  private StreamObserver<WireFrame> uplink(StreamObserver<TransportMethods.Ack> responseObserver) {
    // The callbacks of one client-streaming call are serialized by gRPC on the call executor, so the
    // consumed counter below needs no synchronization.
    String tenant = Objects.requireNonNull(TransportMethods.PEER_APP_NAME.get(), "missing peer app name");
    ServerCallStreamObserver<TransportMethods.Ack> call = (ServerCallStreamObserver<
      TransportMethods.Ack
    >) responseObserver;
    // Disabled before admission check so a refused stream receives no implicit prefetch grant.
    call.disableAutoInboundFlowControl();
    UplinkCall handle = new UplinkCall(call);
    boolean admitted;
    synchronized (uplinkLock) {
      // Admission and the close sweep share this lock, so this stream is either in the sweep's
      // snapshot or refused here — never registered afterwards, where nobody would close it and the
      // graceful wait would run to its deadline.
      admitted = accepting && !uplinksClosed;
      if (admitted) {
        uplinks.add(handle);
      }
    }
    if (!admitted) {
      // Refused before any inbound frame is granted: no prefetch, no registration, and a peer that
      // learns the Worker is going away instead of streaming into a half that is never read.
      call.onError(SHUTTING_DOWN.asRuntimeException());
      return IgnoredUplink.INSTANCE;
    }

    handle.request(UPLINK_PREFETCH);
    return new StreamObserver<>() {
      private int accepted;
      private int consumed;

      @Override
      public void onNext(WireFrame frame) {
        try {
          if (!accepting) {
            // Shutdown is draining the planes this frame feeds; dispatching it would submit a
            // promotion nobody will deliver. The flow-control refill below still runs.
            return;
          }
          byte tag = frame.tag();
          BiConsumer<String, WireFrame> handler = tag > 0 && tag < WireFrame.TAG_COUNT ? handlers[tag] : null;
          if (handler == null) {
            log.debug("No handler for wire frame tag {}; frame dropped", tag);
            return;
          }
          try {
            handler.accept(tenant, frame);
            accepted++;
          } catch (RuntimeException e) {
            log.warn("Wire frame tag {} handler failed for app={}; frame dropped", tag, tenant, e);
          }
        } finally {
          // Refill at half the window: a per-frame request is the dispatch cost this window exists
          // to remove, and waiting for the window to empty would leave the deframer idle while the
          // handler runs. The outstanding count still never exceeds UPLINK_PREFETCH.
          if (++consumed >= UPLINK_REFILL) {
            consumed = 0;
            handle.request(UPLINK_REFILL);
          }
        }
      }

      @Override
      public void onError(Throwable t) {
        handle.markFinished();
        deregister(handle);
        logUplinkClosed(t);
      }

      @Override
      public void onCompleted() {
        deregister(handle);
        handle.complete(accepted);
      }
    };
  }

  /**
   * Removes one uplink from the sweep's set.
   *
   * @param handle the stream that ended
   */
  private void deregister(UplinkCall handle) {
    synchronized (uplinkLock) {
      uplinks.remove(handle);
    }
  }

  /** Logs an uplink failure: a verdict the peer will repeat is a warning, the rest is chatter. */
  private static void logUplinkClosed(Throwable failure) {
    Status.Code code = Status.fromThrowable(failure).getCode();
    if (code == Status.Code.RESOURCE_EXHAUSTED) {
      log.warn("Uplink reset by its peer ({}): {}", code, failure.getMessage());
    } else {
      log.debug("Uplink closed", failure);
    }
  }

  private void downlink(TransportMethods.Empty ignored, StreamObserver<WireFrame> responseObserver) {
    ExecutorService drains = this.drainExecutor;
    if (drains == null || !accepting) {
      // The server was closed (or is closing) while this stream was being established: there is no
      // executor left to drain a backlog, and a session nobody can drain would hold a stream open
      // forever.
      responseObserver.onError(SHUTTING_DOWN.asRuntimeException());
      return;
    }

    String tenant = Objects.requireNonNull(TransportMethods.PEER_APP_NAME.get(), "missing peer app name");
    TenantEndpoint endpoint = Objects.requireNonNull(tenants.get(tenant), "unknown authenticated tenant");
    String instanceId = TransportMethods.PEER_INSTANCE_ID.get();
    ServerCallStreamObserver<WireFrame> observer = (ServerCallStreamObserver<WireFrame>) responseObserver;
    Function<String, WireFrame> greetingSource = greeting;
    SessionRegistry.Session session = endpoint.sessions.openIfAccepting(
      instanceId,
      observer,
      greetingSource == null ? null : greetingSource.apply(tenant),
      tuning.outboundCapacity(),
      tuning.outboundQueueBytes(),
      drains,
      () -> accepting
    );

    if (session == null) {
      responseObserver.onError(SHUTTING_DOWN.asRuntimeException());
      return;
    }
    if (session.isClosed()) {
      log.debug(
        "Downlink closed before activation for app={}, instance={} (cancelled or shutting down)",
        tenant,
        instanceId
      );
      return;
    }

    log.debug("App session opened: app={}, instance={}", tenant, instanceId);
    BiConsumer<String, FrameSender> hook = sessionOpened;
    if (hook != null) {
      try {
        // Bound to this session alone: the hook pushes state one peer needs, and a broadcast
        // would repeat it for every other instance on every connect.
        hook.accept(tenant, endpoint.sessions.senderFor(session));
      } catch (RuntimeException e) {
        log.warn("Session-open hook failed for app={}, instance={}", tenant, instanceId, e);
      }
    }
    // The stream stays open until the client cancels; the session's cancel handler deregisters it.
  }

  /** Per-tenant credential policy pairing validated bearer tokens with mTLS client identity rules. */
  public record TenantAccess(List<String> authTokens, List<String> allowedClientIdentities) {
    public TenantAccess {
      authTokens = TransportProperties.requireNormalizedAuthTokens("zeta.transport.auth-tokens", authTokens);
      allowedClientIdentities = TransportProperties.requireNormalizedClientIdentities(
        "zeta.transport.tls.allowed-client-identities",
        allowedClientIdentities
      );
    }
  }

  /** Per-tenant authentication tokens, client identity allowlist, and isolated fan-out session index. */
  private static final class TenantEndpoint {

    private final SessionRegistry sessions;
    private final AtomicReference<List<byte[]>> acceptedTokens;
    private final AtomicReference<ClientIdentityMatcher> allowedIdentities;

    private TenantEndpoint(
      List<String> authTokens,
      List<String> allowedClientIdentities,
      int fanoutShards,
      int maxBatchBytes
    ) {
      this.acceptedTokens = new AtomicReference<>(encodeTokens(authTokens));
      this.allowedIdentities = new AtomicReference<>(ClientIdentityMatcher.compile(allowedClientIdentities));
      this.sessions = new SessionRegistry(fanoutShards, maxBatchBytes);
    }

    private void updateAuthTokens(List<String> tokens) {
      acceptedTokens.set(normalizeTokens(tokens));
    }

    private void updateAllowedClientIdentities(List<String> identities) {
      allowedIdentities.set(ClientIdentityMatcher.compile(identities));
    }

    private ClientIdentityMatcher clientIdentityMatcher() {
      return allowedIdentities.get();
    }

    private boolean verifyClientCertificate(@Nullable X509Certificate certificate) {
      return allowedIdentities.get().matches(certificate);
    }

    private boolean verifyAuthToken(@Nullable String token) {
      List<byte[]> expected = acceptedTokens.get();
      if (expected.isEmpty()) {
        return true;
      }
      if (token == null) {
        return false;
      }
      byte[] supplied = token.getBytes(StandardCharsets.UTF_8);
      boolean matched = false;
      for (byte[] candidate : expected) {
        matched |= MessageDigest.isEqual(candidate, supplied);
      }
      return matched;
    }
  }

  /**
   * One registered uplink synchronizing all {@link ServerCallStreamObserver} operations.
   *
   * <p>A {@code ServerCallStreamObserver} is not thread-safe: {@link #closeUplinks()} may invoke
   * {@code onError} on the shutdown thread concurrently with {@code request}, {@code onNext}, or
   * {@code onCompleted} on the gRPC callback thread. Serializing every observer call on this handle
   * outside {@link #uplinkLock} ensures at most one terminal signal and prevents concurrent access.
   */
  private static final class UplinkCall {

    private final ServerCallStreamObserver<TransportMethods.Ack> call;

    @GuardedBy("this")
    private boolean finished;

    private UplinkCall(ServerCallStreamObserver<TransportMethods.Ack> call) {
      this.call = call;
    }

    synchronized void request(int count) {
      if (finished) {
        return;
      }
      try {
        call.request(count);
      } catch (IllegalStateException ignored) {
        // The peer cancelled or closed the call.
      }
    }

    synchronized void markFinished() {
      finished = true;
    }

    synchronized void complete(int accepted) {
      if (finished) {
        return;
      }
      finished = true;
      try {
        call.onNext(new TransportMethods.Ack(accepted));
        call.onCompleted();
      } catch (RuntimeException e) {
        log.debug("Uplink closed before its terminal ack could be sent", e);
      }
    }

    synchronized void fail() {
      if (finished) {
        return;
      }
      finished = true;
      try {
        call.onError(SHUTTING_DOWN.asRuntimeException());
      } catch (RuntimeException ignored) {
        // Already completed, or cancelled by its peer.
      }
    }
  }

  /**
   * The observer returned for a stream refused at admission on an already closing endpoint. Its call
   * is ended before it is returned, so every callback arrives on a closed stream and none is
   * expected to do any work.
   */
  private static final class IgnoredUplink implements StreamObserver<WireFrame> {

    private static final IgnoredUplink INSTANCE = new IgnoredUplink();

    @Override
    public void onNext(WireFrame frame) {}

    @Override
    public void onError(Throwable t) {}

    @Override
    public void onCompleted() {}
  }

  /**
   * Rejects any RPC whose call metadata omits a non-blank tenant or instance id, names an unknown
   * tenant, or fails that tenant's auth-token check in {@code startCall}, and binds both
   * {@link TransportMethods#PEER_APP_NAME} and {@link TransportMethods#PEER_INSTANCE_ID}.
   *
   * <p>Gating {@code startCall} prevents a rejected peer from entering {@link #UPLINK_PREFETCH},
   * opening a downlink session, or deframing a single message before seeing its refusal status.
   */
  private record TenantGate(Map<String, TenantEndpoint> tenants) implements ServerInterceptor {
    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
      ServerCall<ReqT, RespT> call,
      Metadata headers,
      ServerCallHandler<ReqT, RespT> next
    ) {
      String tenant = headers.get(TransportMethods.APP_NAME);
      String instance = headers.get(TransportMethods.INSTANCE_ID);
      Status refusal;
      if (tenant == null || tenant.isBlank() || instance == null || instance.isBlank()) {
        refusal = Status.INVALID_ARGUMENT.withDescription("appName and instanceId must not be blank");
      } else {
        TenantEndpoint endpoint = tenants.get(tenant);
        if (endpoint == null) {
          refusal = Status.PERMISSION_DENIED.withDescription("this Worker does not serve tenant '" + tenant + "'");
        } else if (!endpoint.verifyAuthToken(headers.get(TransportMethods.AUTH_TOKEN))) {
          refusal = Status.UNAUTHENTICATED.withDescription("invalid or missing auth token");
        } else {
          refusal = verifyPeerIdentity(call, tenant, endpoint);
          if (refusal == null) {
            Context context = Context.current()
              .withValue(TransportMethods.PEER_APP_NAME, tenant)
              .withValue(TransportMethods.PEER_INSTANCE_ID, instance);
            return Contexts.interceptCall(context, call, headers, next);
          }
        }
      }

      call.close(refusal, new Metadata());
      log.warn("Rejected {} handshake: {}", call.getMethodDescriptor().getBareMethodName(), refusal.getDescription());
      return new ServerCall.Listener<>() {};
    }

    private static @Nullable Status verifyPeerIdentity(ServerCall<?, ?> call, String tenant, TenantEndpoint endpoint) {
      ClientIdentityMatcher matcher = endpoint.clientIdentityMatcher();
      if (matcher.isEmpty()) {
        return null;
      }
      SSLSession sslSession = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
      if (sslSession == null) {
        return CLIENT_CERT_REQUIRED;
      }
      Certificate[] certificates;
      try {
        certificates = sslSession.getPeerCertificates();
      } catch (SSLPeerUnverifiedException e) {
        return CLIENT_CERT_REQUIRED;
      }
      if (certificates.length == 0 || !(certificates[0] instanceof X509Certificate leaf)) {
        return CLIENT_CERT_REQUIRED;
      }
      return matcher.matches(leaf)
        ? null
        : Status.PERMISSION_DENIED.withDescription(
            "client certificate identity is not authorized for tenant '" + tenant + "'"
          );
    }
  }
}
