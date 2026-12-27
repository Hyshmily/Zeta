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
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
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
   * Resolves the {@code tenant -> effectiveAuthTokens} map and fails fast if top-level
   * {@code zeta.app-name} is customized alongside {@code zeta.worker.tenants}.
   */
  public static Map<String, List<String>> resolveTenantAuthTokens(
    WorkerProperties properties,
    ZetaAppProperties appProperties,
    TransportProperties transportProperties
  ) {
    List<String> inheritedTokens = transportProperties.normalizedAuthTokens();
    Map<String, WorkerProperties.TenantSpec> configured = properties.getTenants();
    if (configured.isEmpty()) {
      return Map.of(appProperties.getAppName(), inheritedTokens);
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
    Map<String, List<String>> tokensByTenant = new LinkedHashMap<>(configured.size());
    for (Map.Entry<String, WorkerProperties.TenantSpec> entry : configured.entrySet()) {
      String tenant = entry.getKey();
      WorkerProperties.TenantSpec spec = entry.getValue();
      DetectionSettings.validateTenantKey(tenant);
      if (spec == null) {
        throw new IllegalStateException("zeta.worker.tenants." + tenant + " must not be null");
      }
      List<String> tokens =
        spec.getAuthTokens() != null ? validateAuthTokens(tenant, spec.getAuthTokens()) : inheritedTokens;
      tokensByTenant.put(tenant, tokens);
    }
    return Collections.unmodifiableMap(tokensByTenant);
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
    @Nullable MeterRegistry meterRegistry
  ) {
    Map<String, List<String>> tenantTokens = resolveTenantAuthTokens(properties, appProperties, transportProperties);
    Map<String, WorkerProperties.TenantSpec> configured = properties.getTenants();
    boolean multiTenant = !configured.isEmpty();
    if (multiTenant && customFrameSender != null) {
      throw new IllegalStateException("Custom FrameSender override is not supported in multi-tenant mode");
    }
    int maxFrameBytes = transportProperties.maxFrameBytes();
    Map<String, TenantRuntime> runtimes = new LinkedHashMap<>(tenantTokens.size());
    try {
      for (Map.Entry<String, List<String>> entry : tenantTokens.entrySet()) {
        String tenant = entry.getKey();
        DetectionSettings settings;
        Path rulesPath;
        if (multiTenant) {
          // resolveTenantAuthTokens already rejected null entries for every key in configured.
          WorkerProperties.TenantSpec spec = Objects.requireNonNull(configured.get(tenant));
          settings = DetectionSettings.ofTenant(tenant, properties, spec);
          rulesPath = resolveTenantRulesPath(spec);
        } else {
          settings = DetectionSettings.of(properties);
          rulesPath = WorkerConfigReloader.resolveRulesPath(properties, environment);
        }
        FrameSender sender = customFrameSender != null ? customFrameSender : frame -> server.broadcast(tenant, frame);
        runtimes.put(
          tenant,
          TenantRuntime.create(
            tenant,
            settings,
            entry.getValue(),
            rulesPath,
            maxFrameBytes,
            identity,
            server,
            sender,
            wheels,
            meterRegistry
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

  private static @Nullable Path resolveTenantRulesPath(WorkerProperties.TenantSpec spec) {
    String explicit = spec.getRulesFile();
    return explicit == null || explicit.isBlank() ? null : Path.of(explicit.trim()).toAbsolutePath().normalize();
  }

  private static List<String> validateAuthTokens(String tenant, List<String> tokens) {
    TransportProperties probe = new TransportProperties();
    probe.setAuthTokens(tokens);
    if (!probe.isAuthTokensValid()) {
      throw new IllegalStateException(
        "zeta.worker.tenants." + tenant + ".auth-tokens must not be null or contain blank entries"
      );
    }
    return probe.normalizedAuthTokens();
  }

  private static void closeQuietly(TenantRuntime runtime) {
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

  /** Marks every tenant's heartbeat producer as draining and broadcasts an immediate heartbeat. */
  public void markDraining() {
    for (TenantRuntime runtime : byName.values()) {
      runtime.heartbeat().markDraining();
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
