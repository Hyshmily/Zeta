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
import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.transport.ClientIdentityMatcher;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.ReloadableTls;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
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
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.ssl.SslBundles;

/**
 * The Worker's stream endpoint: authenticates App uplinks and downlinks against tenant, pool
 * group, bearer tokens, and optional mTLS client identities; applies initial and live
 * {@link WireFrame#TAG_SUBSCRIBE} updates; and dispatches inbound frames by plane tag.
 *
 * <p>Inbound flow control disables auto prefetch and pulls {@link #UPLINK_PREFETCH} frames up
 * front, refilling {@link #UPLINK_REFILL} after each pair consumed so deframed in-flight work stays
 * bounded per session.
 */
@Internal
@Slf4j
public final class GrpcWorkerServer implements AutoCloseable {

  private static final Pattern GROUP_PATTERN = Pattern.compile("^[A-Za-z0-9_-]+$");
  private static final long POOL_SHUTDOWN_TIMEOUT_SECONDS = 2L;
  private static final long FANOUT_DRAIN_TIMEOUT_MS = 1_000L;
  private static final int MAX_FANOUT_BATCH_BYTES = 64 * 1024;
  private static final int DRAIN_THREADS_MAX = 16;
  private static final int MAX_FANOUT_SHARDS = 16;
  private static final int DRAIN_THREADS_MIN = 2;
  private static final int UPLINK_PREFETCH = 4;
  private static final int UPLINK_REFILL = 2;

  private static final Status SHUTTING_DOWN = Status.UNAVAILABLE.withDescription("worker is shutting down");
  private static final Status CLIENT_CERT_REQUIRED = Status.UNAUTHENTICATED.withDescription(
    "mTLS client certificate required"
  );
  private static final String CLIENT_IDENTITY_REQUIRES_MTLS =
    "allowed-client-identities requires mTLS (configure zeta.transport.tls.trust-cert or an SSL bundle truststore)";

  @SuppressWarnings("unchecked")
  private final BiConsumer<String, WireFrame>[] handlers = new BiConsumer[WireFrame.TAG_COUNT];

  private final ReentrantLock lifecycleLock = new ReentrantLock();
  private final Supplier<ServerBuilder<?>> serverBuilderFactory;
  private final @Nullable ReloadableTls reloadableTls;
  private final Map<String, TenantEndpoint> tenants;
  private final @Nullable TenantEndpoint soleTenant;
  private final Object uplinkLock = new Object();
  private final boolean ownsLingerScheduler;
  private final boolean ownsDrainExecutor;
  private final boolean ownsCallExecutor;
  private final TransportTuning tuning;
  private final String group;

  @GuardedBy("uplinkLock")
  private final Set<UplinkCall> uplinks = new HashSet<>();

  @GuardedBy("uplinkLock")
  private boolean uplinksClosed;

  @GuardedBy("lifecycleLock")
  private boolean acceptStopped;

  @GuardedBy("lifecycleLock")
  private boolean closed;

  private volatile @Nullable ScheduledExecutorService lingerScheduler;
  private volatile @Nullable ExecutorService fanoutExecutor;
  private volatile @Nullable ExecutorService drainExecutor;
  private volatile @Nullable ExecutorService callExecutor;
  private volatile boolean accepting;
  private volatile @Nullable Server server;
  private volatile int boundPort = -1;

  private volatile @Nullable Function<String, WireFrame> greeting;
  private volatile @Nullable BiConsumer<String, FrameSender.Target> sessionOpened;
  private volatile @Nullable BiConsumer<String, FrameSender.Target> subscriptionWidened;

  /**
   * Immutable server configuration covering single-tenant, multi-tenant, TLS, and test setups.
   *
   * @param port                 TCP listen port ({@code 0} for ephemeral)
   * @param group                pool group validated on every handshake
   * @param tuning               resolved stream tuning
   * @param tls                  optional TLS/mTLS settings; plaintext when {@code null} or disabled
   * @param sslBundles           optional Spring Boot SSL bundle registry when {@code tls.bundle} is set
   * @param tenants              non-empty map from tenant name to credential policy
   * @param serverBuilderFactory optional custom gRPC builder factory for tests
   * @param callExecutor         optional caller-owned callback executor
   * @param drainExecutor        optional caller-owned slow-session drain executor
   * @param lingerScheduler      optional caller-owned linger scheduler
   */
  public record Config(
    int port,
    String group,
    TransportTuning tuning,
    TransportProperties.@Nullable Tls tls,
    @Nullable SslBundles sslBundles,
    Map<String, TenantAccess> tenants,
    @Nullable Supplier<ServerBuilder<?>> serverBuilderFactory,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor,
    @Nullable ScheduledExecutorService lingerScheduler
  ) {
    /** Validates group, tuning, and tenant credentials. */
    public Config {
      if (group == null || !GROUP_PATTERN.matcher(group.trim()).matches()) {
        throw new IllegalArgumentException("group must match ^[A-Za-z0-9_-]+$, got: " + group);
      }
      group = group.trim();
      Objects.requireNonNull(tuning, "tuning must not be null");
      if (tenants == null || tenants.isEmpty()) {
        throw new IllegalArgumentException("tenants must not be empty");
      }
      for (Map.Entry<String, TenantAccess> entry : tenants.entrySet()) {
        if (entry.getKey() == null || entry.getKey().isBlank()) {
          throw new IllegalArgumentException("tenant appName must not be blank");
        }
        Objects.requireNonNull(
          entry.getValue(),
          () -> "tenantAccess must not be null for tenant '" + entry.getKey() + "'"
        );
      }
      tenants = Map.copyOf(tenants);
    }

    /** Convenience configuration for a plaintext single-tenant server in the default group. */
    public static Config singleTenant(int port, TransportTuning tuning, String appName) {
      return singleTenant(port, ZetaAppProperties.DEFAULT_GROUP, tuning, appName, List.of(), null, null);
    }

    /** Convenience configuration for a single-tenant server with explicit group, auth, and TLS. */
    public static Config singleTenant(
      int port,
      String group,
      TransportTuning tuning,
      String appName,
      List<String> authTokens,
      TransportProperties.@Nullable Tls tls,
      @Nullable SslBundles sslBundles
    ) {
      if (appName == null || appName.isBlank()) {
        throw new IllegalArgumentException("appName must not be blank");
      }
      return new Config(
        port,
        group,
        tuning,
        tls,
        sslBundles,
        Map.of(appName, new TenantAccess(authTokens, List.of())),
        null,
        null,
        null,
        null
      );
    }
  }

  /** Creates a Worker gRPC server from a validated {@link Config}. */
  public GrpcWorkerServer(Config config) {
    Objects.requireNonNull(config, "config must not be null");
    this.group = config.group();
    this.tuning = config.tuning();
    this.tenants = buildTenants(config.tenants(), config.tuning());
    this.soleTenant = this.tenants.size() == 1 ? this.tenants.values().iterator().next() : null;
    this.reloadableTls =
      config.serverBuilderFactory() == null ? openServerTls(this.tenants, config.tls(), config.sslBundles()) : null;
    if (this.reloadableTls == null && hasClientIdentityPolicy(this.tenants)) {
      throw new IllegalStateException(CLIENT_IDENTITY_REQUIRES_MTLS);
    }
    this.serverBuilderFactory =
      config.serverBuilderFactory() != null
        ? config.serverBuilderFactory()
        : serverBuilderFactory(config.port(), this.reloadableTls);
    this.ownsCallExecutor = config.callExecutor() == null;
    this.ownsDrainExecutor = config.drainExecutor() == null;
    this.ownsLingerScheduler = config.lingerScheduler() == null && config.tuning().batchLingerMillis() > 0L;
    this.callExecutor = config.callExecutor();
    this.drainExecutor = config.drainExecutor();
    this.lingerScheduler = config.lingerScheduler();
  }

  private static Map<String, TenantEndpoint> buildTenants(
    Map<String, TenantAccess> tenantAccess,
    TransportTuning tuning
  ) {
    int shards = defaultFanoutShards();
    int maxBatchBytes = Math.min(MAX_FANOUT_BATCH_BYTES, tuning.maxInboundMessageBytes());
    long batchLingerMillis = tuning.batchLingerMillis();
    Map<String, TenantEndpoint> built = new HashMap<>(tenantAccess.size());
    for (Map.Entry<String, TenantAccess> entry : tenantAccess.entrySet()) {
      TenantAccess access = entry.getValue();
      built.put(
        entry.getKey(),
        new TenantEndpoint(
          access.authTokens(),
          access.allowedClientIdentities(),
          shards,
          maxBatchBytes,
          batchLingerMillis
        )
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

  /** Returns the immutable pool group this server accepts. */
  public String group() {
    return group;
  }

  /** Returns the immutable set of configured tenant names. */
  public Set<String> tenants() {
    return tenants.keySet();
  }

  /** Returns whether this server requires trusted mTLS client certificates on new handshakes. */
  public boolean requiresClientAuth() {
    return reloadableTls != null && reloadableTls.requiresClientAuth();
  }

  /** Atomically replaces one tenant's accepted {@code x-zeta-auth} tokens without closing live streams. */
  public void updateAuthTokens(String tenant, List<String> tokens) {
    requireTenant(tenant).updateAuthTokens(tokens);
  }

  /** Atomically replaces one tenant's mTLS client identity allowlist without closing live streams. */
  public void updateAllowedClientIdentities(String tenant, List<String> identities) {
    List<String> normalized = TransportProperties.requireNormalizedClientIdentities(
      "zeta.transport.tls.allowed-client-identities",
      identities
    );
    if (!normalized.isEmpty() && !requiresClientAuth()) {
      throw new IllegalStateException(CLIENT_IDENTITY_REQUIRES_MTLS);
    }
    requireTenant(tenant).updateAllowedClientIdentities(normalized);
  }

  /** Verifies a candidate bearer token against one tenant in constant time. */
  public boolean verifyAuthToken(String tenant, @Nullable String token) {
    return requireTenant(tenant).verifyAuthToken(token);
  }

  /** Verifies a client certificate against one tenant's identity allowlist. */
  public boolean verifyClientCertificate(String tenant, @Nullable X509Certificate certificate) {
    return requireTenant(tenant).verifyClientCertificate(certificate);
  }

  /** Returns the calling RPC's validated tenant name from gRPC context, if present. */
  public @Nullable String currentPeerAppName() {
    return TransportMethods.PEER_APP_NAME.get();
  }

  /** Returns the calling RPC's validated pool group from gRPC context, if present. */
  public @Nullable String currentPeerGroup() {
    return TransportMethods.PEER_GROUP.get();
  }

  /** Returns the calling RPC's validated instance id from gRPC context, if present. */
  public @Nullable String currentPeerInstanceId() {
    return TransportMethods.PEER_INSTANCE_ID.get();
  }

  /** Registers a tenant-aware inbound plane handler before {@link #start()}. */
  public GrpcWorkerServer on(WireFrame.Tag tag, BiConsumer<String, WireFrame> handler) {
    Objects.requireNonNull(tag, "tag must not be null");
    Objects.requireNonNull(handler, "handler must not be null");
    if (tag == WireFrame.Tag.SUBSCRIBE) {
      throw new IllegalArgumentException("TAG_SUBSCRIBE is handled internally by GrpcWorkerServer");
    }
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
   * Registers tenant-aware session-open hooks before {@link #start()}. The greeting supplier runs
   * only after admission succeeds and its frame is queued ahead of every live broadcast.
   */
  public GrpcWorkerServer onSessionOpened(
    @Nullable Function<String, WireFrame> greeting,
    @Nullable BiConsumer<String, FrameSender.Target> hook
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

  /** Registers a callback invoked when a live session widens its subscription on the uplink. */
  public GrpcWorkerServer onSubscriptionWidened(@Nullable BiConsumer<String, FrameSender.Target> hook) {
    lifecycleLock.lock();
    try {
      if (server != null || closed) {
        throw new IllegalStateException("register subscription hook before start()");
      }
      this.subscriptionWidened = hook;
    } finally {
      lifecycleLock.unlock();
    }
    return this;
  }

  /** Binds the port and starts accepting streams. Idempotent. */
  public void start() throws IOException {
    lifecycleLock.lock();
    try {
      if (closed) {
        throw new IllegalStateException("Worker stream endpoint is closed");
      }
      if (server != null) {
        return;
      }
      int threads = Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
      ExecutorService calls =
        callExecutor != null
          ? callExecutor
          : Executors.newFixedThreadPool(threads, new ZetaThreadFactory("zeta-grpc-worker"));
      ExecutorService drains =
        drainExecutor != null
          ? drainExecutor
          : Executors.newFixedThreadPool(
              Math.min(DRAIN_THREADS_MAX, Math.max(DRAIN_THREADS_MIN, threads / 2)),
              new ZetaThreadFactory("zeta-grpc-drain")
            );
      ExecutorService fanout = Executors.newFixedThreadPool(
        defaultFanoutShards(),
        new ZetaThreadFactory("zeta-grpc-fanout")
      );
      ScheduledExecutorService linger = lingerScheduler;
      if (linger == null && ownsLingerScheduler) {
        ScheduledThreadPoolExecutor created = new ScheduledThreadPoolExecutor(
          1,
          new ZetaThreadFactory("zeta-grpc-linger")
        );
        created.setRemoveOnCancelPolicy(true);
        linger = created;
      }

      Server bound = null;
      callExecutor = calls;
      drainExecutor = drains;
      fanoutExecutor = fanout;
      lingerScheduler = linger;
      for (TenantEndpoint endpoint : tenants.values()) {
        endpoint.sessions.attachExecutors(fanout, linger);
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
        for (TenantEndpoint endpoint : tenants.values()) {
          endpoint.sessions.attachExecutors(null, null);
        }
        if (ownsLingerScheduler && linger != null) {
          linger.shutdownNow();
          lingerScheduler = null;
        }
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

      log.info("Worker stream endpoint listening on {} (group={}, tenants={})", boundPort, group, tenants.keySet());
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
    return requireSoleTenant().sessions.sendAll(frame, null);
  }

  /** Offers one frame to every session of the given tenant. */
  public int broadcast(String tenant, WireFrame frame) {
    return requireTenant(tenant).sessions.sendAll(frame, null);
  }

  /** Offers one frame to every session of the given tenant except one instance. */
  public int broadcast(String tenant, WireFrame frame, @Nullable String excludeInstanceId) {
    return requireTenant(tenant).sessions.sendAll(frame, excludeInstanceId);
  }

  /** Returns the session registry of the sole tenant. */
  public SessionRegistry sessions() {
    return requireSoleTenant().sessions;
  }

  /** Returns the session registry of the given tenant. */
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

  /** Stops accepting new streams and inbound frames while keeping established downlinks writable. */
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

  /** Drains pending batches, completes every session and uplink, and shuts down owned executors. */
  @Override
  public void close() {
    Server current;
    ExecutorService calls;
    ExecutorService drains;
    ExecutorService fanout;
    ScheduledExecutorService linger;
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
      linger = lingerScheduler;
      server = null;
      callExecutor = null;
      drainExecutor = null;
      fanoutExecutor = null;
      lingerScheduler = null;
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
    if (ownsLingerScheduler && linger != null) {
      linger.shutdownNow();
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
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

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
    return ServerInterceptors.intercept(service, new TenantGate(group, tenants));
  }

  private StreamObserver<WireFrame> uplink(StreamObserver<TransportMethods.Ack> responseObserver) {
    String tenant = Objects.requireNonNull(TransportMethods.PEER_APP_NAME.get(), "missing peer app name");
    String instanceId = Objects.requireNonNull(TransportMethods.PEER_INSTANCE_ID.get(), "missing peer instance id");
    TenantEndpoint endpoint = Objects.requireNonNull(tenants.get(tenant), "unknown authenticated tenant");
    ServerCallStreamObserver<TransportMethods.Ack> call =
      (ServerCallStreamObserver<TransportMethods.Ack>) responseObserver;
    call.disableAutoInboundFlowControl();
    UplinkCall handle = new UplinkCall(call);
    boolean admitted;
    synchronized (uplinkLock) {
      admitted = accepting && !uplinksClosed;
      if (admitted) {
        uplinks.add(handle);
      }
    }
    if (!admitted) {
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
            return;
          }
          byte tag = frame.tag();
          if (tag == WireFrame.TAG_SUBSCRIBE) {
            if (handleSubscribe(tenant, instanceId, endpoint, frame)) {
              accepted++;
            }
            return;
          }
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

  private boolean handleSubscribe(String tenant, String instanceId, TenantEndpoint endpoint, WireFrame frame) {
    WireCodec.SubscribeMessage message;
    try {
      message = WireCodec.decodeSubscribe(frame);
    } catch (IllegalArgumentException e) {
      log.warn("Dropped malformed TAG_SUBSCRIBE frame for app={}, instance={}: {}", tenant, instanceId, e.getMessage());
      return false;
    }
    if (!message.additive()) {
      log.warn("Dropped non-additive TAG_SUBSCRIBE frame on uplink for app={}, instance={}", tenant, instanceId);
      return false;
    }
    FrameSender.Target widened = endpoint.sessions.updateSubscription(instanceId, message.subscription(), true);
    if (widened != null) {
      BiConsumer<String, FrameSender.Target> hook = subscriptionWidened;
      if (hook != null) {
        try {
          hook.accept(tenant, widened);
        } catch (RuntimeException e) {
          log.warn("Subscription-widened hook failed for app={}, instance={}", tenant, instanceId, e);
        }
      }
    }
    return true;
  }

  private void deregister(UplinkCall handle) {
    synchronized (uplinkLock) {
      uplinks.remove(handle);
    }
  }

  private static void logUplinkClosed(Throwable failure) {
    Status.Code code = Status.fromThrowable(failure).getCode();
    if (code == Status.Code.RESOURCE_EXHAUSTED) {
      log.warn("Uplink reset by its peer ({}): {}", code, failure.getMessage());
    } else {
      log.debug("Uplink closed", failure);
    }
  }

  private void downlink(WireFrame subscribeFrame, StreamObserver<WireFrame> responseObserver) {
    ExecutorService drains = this.drainExecutor;
    if (drains == null || !accepting) {
      responseObserver.onError(SHUTTING_DOWN.asRuntimeException());
      return;
    }

    WireCodec.SubscribeMessage subscribe;
    try {
      subscribe = WireCodec.decodeSubscribe(subscribeFrame);
    } catch (IllegalArgumentException e) {
      responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
      return;
    }
    if (subscribe.additive()) {
      responseObserver.onError(
        Status.INVALID_ARGUMENT.withDescription(
          "Initial DOWNLINK TAG_SUBSCRIBE must not set additive flag"
        ).asRuntimeException()
      );
      return;
    }

    String tenant = Objects.requireNonNull(TransportMethods.PEER_APP_NAME.get(), "missing peer app name");
    String instanceId = Objects.requireNonNull(TransportMethods.PEER_INSTANCE_ID.get(), "missing peer instance id");
    TenantEndpoint endpoint = Objects.requireNonNull(tenants.get(tenant), "unknown authenticated tenant");
    ServerCallStreamObserver<WireFrame> observer = (ServerCallStreamObserver<WireFrame>) responseObserver;
    Function<String, WireFrame> greetingSource = greeting;
    Supplier<WireFrame> greetingSupplier = greetingSource == null ? null : () -> greetingSource.apply(tenant);
    SessionRegistry.Session session = endpoint.sessions.openIfAccepting(
      instanceId,
      observer,
      subscribe.subscription(),
      greetingSupplier,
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

    var openedSub = session.subscription();
    log.debug(
      "App session opened: app={}, group={}, instance={}, wildcard={}, prefixes={}",
      tenant,
      group,
      instanceId,
      openedSub.isWildcard(),
      openedSub.prefixCount()
    );
    BiConsumer<String, FrameSender.Target> hook = sessionOpened;
    if (hook != null) {
      try {
        hook.accept(tenant, endpoint.sessions.targetFor(session));
      } catch (RuntimeException e) {
        log.warn("Session-open hook failed for app={}, instance={}", tenant, instanceId, e);
      }
    }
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

  private static final class TenantEndpoint {

    private final SessionRegistry sessions;
    private final AtomicReference<List<byte[]>> acceptedTokens;
    private final AtomicReference<ClientIdentityMatcher> allowedIdentities;

    private TenantEndpoint(
      List<String> authTokens,
      List<String> allowedClientIdentities,
      int fanoutShards,
      int maxBatchBytes,
      long batchLingerMillis
    ) {
      this.acceptedTokens = new AtomicReference<>(encodeTokens(authTokens));
      this.allowedIdentities = new AtomicReference<>(ClientIdentityMatcher.compile(allowedClientIdentities));
      this.sessions = new SessionRegistry(fanoutShards, maxBatchBytes, batchLingerMillis);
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

  /** Serializes all {@link ServerCallStreamObserver} calls for one uplink outside {@link #uplinkLock}. */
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
        // Peer cancelled or closed the call.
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
        // Already completed or cancelled by its peer.
      }
    }
  }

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
   * Validates tenant, pool group, instance id, bearer token, and optional mTLS leaf identity in
   * {@code startCall} before granting prefetch or opening a downlink session.
   */
  private record TenantGate(String expectedGroup, Map<String, TenantEndpoint> tenants) implements ServerInterceptor {
    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
      ServerCall<ReqT, RespT> call,
      Metadata headers,
      ServerCallHandler<ReqT, RespT> next
    ) {
      String tenant = headers.get(TransportMethods.APP_NAME);
      String group = headers.get(TransportMethods.GROUP);
      String instance = headers.get(TransportMethods.INSTANCE_ID);
      if (
        tenant == null || tenant.isBlank() || group == null || group.isBlank() || instance == null || instance.isBlank()
      ) {
        return reject(
          call,
          Status.INVALID_ARGUMENT.withDescription("appName, group, and instanceId must not be blank")
        );
      }
      if (!expectedGroup.equals(group)) {
        return reject(
          call,
          Status.PERMISSION_DENIED.withDescription(
            "this Worker serves group '" + expectedGroup + "', not '" + group + "'"
          )
        );
      }
      TenantEndpoint endpoint = tenants.get(tenant);
      if (endpoint == null) {
        return reject(
          call,
          Status.PERMISSION_DENIED.withDescription("this Worker does not serve tenant '" + tenant + "'")
        );
      }
      if (!endpoint.verifyAuthToken(headers.get(TransportMethods.AUTH_TOKEN))) {
        return reject(call, Status.UNAUTHENTICATED.withDescription("invalid or missing auth token"));
      }
      Status certRefusal = verifyPeerIdentity(call, tenant, endpoint);
      if (certRefusal != null) {
        return reject(call, certRefusal);
      }

      Context context = Context.current()
        .withValue(TransportMethods.PEER_APP_NAME, tenant)
        .withValue(TransportMethods.PEER_GROUP, group)
        .withValue(TransportMethods.PEER_INSTANCE_ID, instance);
      return Contexts.interceptCall(context, call, headers, next);
    }

    private static <ReqT, RespT> ServerCall.Listener<ReqT> reject(ServerCall<ReqT, RespT> call, Status refusal) {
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
