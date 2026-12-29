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
package io.github.hyshmily.zeta.worker.config;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.endpoint.ZetaWorkerEndpoint;
import io.github.hyshmily.zeta.worker.snapshot.SnapshotSettings;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.core.env.Environment;

/**
 * Registry of all active {@link TenantRuntime}s in a Worker process.
 *
 * <p>Single-tenant deployments hold a one-entry map keyed by {@code zeta.app-name}; multi-tenant
 * deployments hold one entry per key in {@code zeta.worker.tenants}.
 */
@Internal
@Slf4j
public final class TenantRuntimes implements AutoCloseable {

  private final Map<String, TenantRuntime> byName;
  private final @Nullable TenantRuntime sole;

  private TenantRuntimes(Map<String, TenantRuntime> byName) {
    this.byName = Collections.unmodifiableMap(new LinkedHashMap<>(byName));
    this.sole = this.byName.size() == 1 ? this.byName.values().iterator().next() : null;
  }

  /**
   * Resolved startup snapshot shared between {@link GrpcWorkerServer} and {@link TenantRuntimes} so
   * every explicit {@code rules-file} is read, parsed, and validated once with zero TOCTOU drift.
   */
  @Internal
  public static final class StartupPlan {

    private final Map<String, GrpcWorkerServer.TenantAccess> tenantAccess;
    private final Map<String, TenantPlan> tenants;
    private final boolean multiTenant;

    private StartupPlan(
      Map<String, TenantPlan> tenants,
      Map<String, GrpcWorkerServer.TenantAccess> tenantAccess,
      boolean multiTenant
    ) {
      this.tenants = Collections.unmodifiableMap(tenants);
      this.tenantAccess = Collections.unmodifiableMap(tenantAccess);
      this.multiTenant = multiTenant;
    }

    /** Returns the resolved {@code tenant -> TenantAccess} map for {@link GrpcWorkerServer}. */
    public Map<String, GrpcWorkerServer.TenantAccess> tenantAccess() {
      return tenantAccess;
    }

    boolean multiTenant() {
      return multiTenant;
    }

    Collection<TenantPlan> tenants() {
      return tenants.values();
    }
  }

  private static SnapshotSettings resolveSnapshot(
    WorkerProperties properties,
    WorkerProperties.@Nullable SnapshotOverride override
  ) {
    WorkerProperties.Snapshot base = properties.getSnapshot();
    boolean enabled = pick(override == null ? null : override.getEnabled(), base.isEnabled());
    String dir = pick(override == null ? null : override.getDir(), base.getDir());
    java.time.Duration interval = pick(
      override == null ? null : override.getExportInterval(),
      base.getExportInterval()
    );
    boolean exportOnShutdown = pick(
      override == null ? null : override.getExportOnShutdown(),
      base.isExportOnShutdown()
    );
    boolean replayOnStartup = pick(override == null ? null : override.getReplayOnStartup(), base.isReplayOnStartup());
    int maxEntries = pick(override == null ? null : override.getMaxEntries(), base.getMaxEntries());
    java.time.Duration maxAge = pick(override == null ? null : override.getMaxAge(), base.getMaxAge());
    int replayRate = pick(override == null ? null : override.getReplayRate(), base.getReplayRate());
    java.time.Duration replayHold = pick(override == null ? null : override.getReplayHold(), base.getReplayHold());
    return new SnapshotSettings(
      enabled,
      dir,
      properties.getEpochFile(),
      interval.toMillis(),
      exportOnShutdown,
      replayOnStartup,
      maxEntries,
      maxAge.toMillis(),
      replayRate,
      replayHold.toMillis()
    );
  }

  private static <T> T pick(@Nullable T override, T fallback) {
    return override != null ? override : fallback;
  }

  record TenantPlan(
    String tenant,
    DetectionSettings settings,
    GrpcWorkerServer.TenantAccess access,
    WorkerProperties.RuleDefaults baseDefaults,
    List<WorkerProperties.RuleSpec> baseRules,
    SnapshotSettings snapshot,
    @Nullable Path rulesPath,
    boolean seeded,
    byte @Nullable [] initialFingerprint
  ) {}

  /**
   * Resolves every tenant's effective startup settings, access policy, and watched-file fingerprint
   * in one pass, failing fast if top-level {@code zeta.app-name} is customized alongside
   * {@code zeta.worker.tenants} or any explicit {@code rules-file} is invalid.
   */
  public static StartupPlan resolveStartup(
    WorkerProperties properties,
    ZetaAppProperties appProperties,
    TransportProperties transportProperties,
    @Nullable Environment environment
  ) {
    List<String> inheritedTokens = TransportProperties.requireNormalizedAuthTokens(
      "zeta.transport.auth-tokens",
      transportProperties.getAuthTokens()
    );
    List<String> inheritedIdentities = TransportProperties.requireNormalizedClientIdentities(
      "zeta.transport.tls.allowed-client-identities",
      transportProperties.getTls().getAllowedClientIdentities()
    );

    Map<String, WorkerProperties.TenantSpec> configured = properties.getTenants();
    if (configured.isEmpty()) {
      String tenant = appProperties.getAppName();
      Path explicitPath = WorkerConfigReloader.normalizeExplicitRulesPath(properties.getRulesFile());
      Path rulesPath =
        explicitPath != null
          ? explicitPath
          : environment != null
            ? WorkerConfigReloader.resolveRulesPath(properties, environment)
            : null;
      TenantPlan plan = resolveTenantPlan(
        tenant,
        DetectionSettings.of(properties, false),
        DetectionSettings.effectiveDefaults(properties, null),
        DetectionSettings.effectiveRules(properties, null),
        resolveSnapshot(properties, null),
        inheritedTokens,
        inheritedIdentities,
        explicitPath,
        rulesPath
      );
      return new StartupPlan(Map.of(tenant, plan), Map.of(tenant, plan.access()), false);
    }

    if (!appProperties.isDefaultAppName()) {
      throw new IllegalStateException(
        "zeta.app-name must remain '" +
          ZetaAppProperties.DEFAULT_APP_NAME +
          "' when zeta.worker.tenants is configured, got '" +
          appProperties.getAppName() +
          "'"
      );
    }

    Map<String, TenantPlan> plans = new LinkedHashMap<>(configured.size());
    Map<String, GrpcWorkerServer.TenantAccess> accessByTenant = new LinkedHashMap<>(configured.size());
    for (Map.Entry<String, WorkerProperties.TenantSpec> entry : configured.entrySet()) {
      String tenant = entry.getKey();
      WorkerProperties.TenantSpec spec = entry.getValue();
      DetectionSettings.validateTenantKey(tenant);
      if (spec == null) {
        throw new IllegalStateException("zeta.worker.tenants." + tenant + " must not be null");
      }

      List<String> tokens =
        spec.getAuthTokens() != null
          ? TransportProperties.requireNormalizedAuthTokens(
              "zeta.worker.tenants." + tenant + ".auth-tokens",
              spec.getAuthTokens()
            )
          : inheritedTokens;
      List<String> identities =
        spec.getAllowedClientIdentities() != null
          ? TransportProperties.requireNormalizedClientIdentities(
              "zeta.worker.tenants." + tenant + ".allowed-client-identities",
              spec.getAllowedClientIdentities()
            )
          : inheritedIdentities;
      Path explicitPath = WorkerConfigReloader.normalizeExplicitRulesPath(spec.getRulesFile());

      TenantPlan plan = resolveTenantPlan(
        tenant,
        DetectionSettings.ofTenant(tenant, properties, spec, false),
        DetectionSettings.effectiveDefaults(properties, spec),
        DetectionSettings.effectiveRules(properties, spec),
        resolveSnapshot(properties, spec.getSnapshot()),
        tokens,
        identities,
        explicitPath,
        explicitPath
      );
      plans.put(tenant, plan);
      accessByTenant.put(tenant, plan.access());
    }
    return new StartupPlan(plans, accessByTenant, true);
  }

  private static TenantPlan resolveTenantPlan(
    String tenant,
    DetectionSettings baseSettings,
    WorkerProperties.RuleDefaults baseDefaults,
    List<WorkerProperties.RuleSpec> baseRules,
    SnapshotSettings snapshot,
    List<String> baseTokens,
    List<String> baseIdentities,
    @Nullable Path explicitPath,
    @Nullable Path rulesPath
  ) {
    DetectionSettings settings = baseSettings;
    List<String> tokens = baseTokens;
    List<String> identities = baseIdentities;
    byte[] initialFingerprint = null;

    if (explicitPath != null) {
      WorkerConfigReloader.LoadedConfig loaded = WorkerConfigReloader.loadStartupConfig(
        explicitPath,
        baseSettings.window(),
        tenant,
        baseDefaults,
        baseRules
      );
      if (loaded != null) {
        settings = baseSettings.withRuleSet(loaded.ruleSet());
        initialFingerprint = loaded.fingerprint();
        if (loaded.authTokens() != null) {
          tokens = loaded.authTokens();
        }
        if (loaded.allowedClientIdentities() != null) {
          identities = loaded.allowedClientIdentities();
        }
      }
    }

    // Emit low-threshold and capacity/hysteresis warnings once against the effective startup RuleSet.
    settings.warnLowThresholds();
    settings.warn();

    return new TenantPlan(
      tenant,
      settings,
      new GrpcWorkerServer.TenantAccess(tokens, identities),
      baseDefaults,
      baseRules,
      snapshot,
      rulesPath,
      explicitPath != null,
      initialFingerprint
    );
  }

  /**
   * Resolves the {@code tenant -> TenantAccess} map (including startup overrides from any existing
   * explicit {@code rules-file}) and fails fast if top-level {@code zeta.app-name} is customized
   * alongside {@code zeta.worker.tenants}.
   */
  public static Map<String, GrpcWorkerServer.TenantAccess> resolveTenantAccess(
    WorkerProperties properties,
    ZetaAppProperties appProperties,
    TransportProperties transportProperties
  ) {
    return resolveStartup(properties, appProperties, transportProperties, null).tenantAccess();
  }

  /** Creates every {@link TenantRuntime} using one unified path for single- and multi-tenant modes. */
  public static TenantRuntimes create(
    WorkerProperties properties,
    ZetaAppProperties appProperties,
    TransportProperties transportProperties,
    Environment environment,
    WorkerIdentity identity,
    GrpcWorkerServer server,
    @Nullable FrameSender customFrameSender,
    CoolingWheels wheels,
    @Nullable MeterRegistry meterRegistry,
    ScheduledExecutorService controlScheduler,
    ScheduledExecutorService sweepScheduler
  ) {
    return create(
      resolveStartup(properties, appProperties, transportProperties, environment),
      transportProperties,
      identity,
      server,
      customFrameSender,
      wheels,
      meterRegistry,
      controlScheduler,
      sweepScheduler
    );
  }

  /**
   * Creates every {@link TenantRuntime} from a pre-resolved {@link StartupPlan} with shared
   * control and sweep schedulers driving warm-up, activation, and hotspot replay.
   */
  public static TenantRuntimes create(
    StartupPlan plan,
    TransportProperties transportProperties,
    WorkerIdentity identity,
    GrpcWorkerServer server,
    @Nullable FrameSender customFrameSender,
    CoolingWheels wheels,
    @Nullable MeterRegistry meterRegistry,
    ScheduledExecutorService controlScheduler,
    ScheduledExecutorService sweepScheduler
  ) {
    if (plan.multiTenant() && customFrameSender != null) {
      throw new IllegalStateException("Custom FrameSender override is not supported in multi-tenant mode");
    }

    int maxFrameBytes = transportProperties.maxFrameBytes();
    boolean checkServerSessions = customFrameSender == null;
    Map<String, TenantRuntime> runtimes = new LinkedHashMap<>(plan.tenants().size());
    try {
      for (TenantPlan tenantPlan : plan.tenants()) {
        String tenant = tenantPlan.tenant();
        FrameSender sender = customFrameSender != null ? customFrameSender : frame -> server.broadcast(tenant, frame);
        runtimes.put(
          tenant,
          TenantRuntime.create(
            tenantPlan,
            maxFrameBytes,
            identity,
            server,
            sender,
            wheels,
            meterRegistry,
            controlScheduler,
            sweepScheduler,
            checkServerSessions
          )
        );
      }
      return new TenantRuntimes(runtimes);
    } catch (RuntimeException e) {
      for (TenantRuntime runtime : runtimes.values()) {
        closeQuietly(runtime);
      }
      throw e;
    }
  }

  private static void closeQuietly(TenantRuntime runtime) {
    try {
      runtime.lifecycle().close();
    } catch (RuntimeException e) {
      log.debug("Failed closing lifecycle for tenant '{}'", runtime.appName(), e);
    }

    try {
      runtime.replayer().cancel();
    } catch (RuntimeException e) {
      log.debug("Failed cancelling hotspot replay for tenant '{}'", runtime.appName(), e);
    }

    try {
      runtime.reloader().close();
    } catch (RuntimeException e) {
      log.debug("Failed closing reloader for tenant '{}'", runtime.appName(), e);
    }

    try {
      runtime.dispatcher().shutdown();
    } catch (RuntimeException e) {
      log.debug("Failed shutting down dispatcher for tenant '{}'", runtime.appName(), e);
    }
  }

  /** Returns the sole tenant runtime in single-tenant mode, or throws when multiple tenants exist. */
  public TenantRuntime sole() {
    if (sole == null) {
      throw new IllegalStateException("Expected 1 tenant runtime, found " + byName.size());
    }
    return sole;
  }

  /** Looks up one tenant runtime by exact application name. */
  public @Nullable TenantRuntime get(String tenant) {
    return byName.get(tenant);
  }

  /** Returns the runtime for {@code tenant} or throws {@link IllegalArgumentException} if unknown. */
  public TenantRuntime require(String tenant) {
    TenantRuntime runtime = byName.get(tenant);
    if (runtime == null) {
      throw new IllegalArgumentException("Unknown tenant: " + tenant);
    }
    return runtime;
  }

  /** Returns every configured tenant name in declaration order. */
  public Set<String> names() {
    return byName.keySet();
  }

  /** Returns every configured tenant runtime in declaration order. */
  public Collection<TenantRuntime> all() {
    return byName.values();
  }

  /** Returns the number of configured tenants. */
  public int size() {
    return byName.size();
  }

  /** Cancels active replays, marks every tenant draining, and broadcasts an immediate draining heartbeat. */
  public void markDraining() {
    for (TenantRuntime runtime : byName.values()) {
      runtime.replayer().cancel();
      runtime.lifecycle().markDraining();
    }
  }

  /** Runs best-effort shutdown snapshot exports across all tenants configured for export-on-shutdown. */
  public void exportSnapshotsOnShutdown() {
    for (TenantRuntime runtime : byName.values()) {
      runtime.exportSnapshotOnShutdown();
    }
  }

  /** Builds ordered {@link ZetaWorkerEndpoint.TenantView}s backed by the shared cooling wheels. */
  Map<String, ZetaWorkerEndpoint.TenantView> endpointViews(GrpcWorkerServer server, CoolingWheels wheels) {
    Map<String, ZetaWorkerEndpoint.TenantView> views = new LinkedHashMap<>(byName.size());
    for (Map.Entry<String, TenantRuntime> entry : byName.entrySet()) {
      views.put(entry.getKey(), entry.getValue().endpointView(server, wheels));
    }
    return views;
  }

  @Override
  public void close() {
    for (TenantRuntime runtime : byName.values()) {
      closeQuietly(runtime);
    }
  }
}
