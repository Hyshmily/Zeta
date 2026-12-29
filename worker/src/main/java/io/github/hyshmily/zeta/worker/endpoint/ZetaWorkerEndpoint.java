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
package io.github.hyshmily.zeta.worker.endpoint;

import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleReloader;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.lifecycle.WorkerLifecycle;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.lang.Nullable;

/**
 * Actuator {@code /actuator/zeta} endpoint on the Worker (id {@code zeta}): exposes identity,
 * session counts, window geometry, rule counters, optional approaching-hot preview, optional per-key
 * diagnostic state, and live rule reloads across single-tenant and multi-tenant modes.
 *
 * <p>Per-key queries reject blank keys with HTTP 400 and redact keys when
 * {@code zeta.monitor.redact-keys=true}. {@code candidates} must be in {@code [1, 200]} when set.
 */
@Internal
@Endpoint(id = "zeta")
public class ZetaWorkerEndpoint {

  /** Maximum number of approaching-hot preview candidates accepted by {@link #info}. */
  public static final int MAX_CANDIDATES = 200;

  private final @org.jspecify.annotations.Nullable TenantView soleTenant;
  private final Map<String, TenantView> tenants;
  private final KeyRedactor keyRedactor;
  private final WorkerIdentity identity;

  /** Per-tenant view backing {@code /actuator/zeta} without coupling {@code endpoint} to {@code config}. */
  @Internal
  public record TenantView(
    String appName,
    RuleResolver rules,
    WindowGeometry window,
    HotKeyRegistry registry,
    CoolingWheels wheels,
    SlidingWindowDetector detector,
    SessionRegistry sessions,
    @org.jspecify.annotations.Nullable LongSupplier trafficWindowTotal,
    @org.jspecify.annotations.Nullable RuleReloader reloader,
    Predicate<@org.jspecify.annotations.Nullable String> authVerifier,
    @org.jspecify.annotations.Nullable WorkerLifecycle lifecycle
  ) {
    /** Convenience constructor for views without an explicit {@link WorkerLifecycle}. */
    public TenantView(
      String appName,
      RuleResolver rules,
      WindowGeometry window,
      HotKeyRegistry registry,
      CoolingWheels wheels,
      SlidingWindowDetector detector,
      SessionRegistry sessions,
      @org.jspecify.annotations.Nullable LongSupplier trafficWindowTotal,
      @org.jspecify.annotations.Nullable RuleReloader reloader,
      Predicate<@org.jspecify.annotations.Nullable String> authVerifier
    ) {
      this(
        appName,
        rules,
        window,
        registry,
        wheels,
        detector,
        sessions,
        trafficWindowTotal,
        reloader,
        authVerifier,
        null
      );
    }
  }

  /** Single-tenant convenience constructor. */
  public ZetaWorkerEndpoint(
    RuleResolver rules,
    WindowGeometry window,
    HotKeyRegistry registry,
    CoolingWheels wheels,
    SlidingWindowDetector detector,
    KeyRedactor keyRedactor,
    WorkerIdentity identity,
    String appName,
    SessionRegistry sessions,
    @org.jspecify.annotations.Nullable RuleReloader reloader,
    Predicate<@org.jspecify.annotations.Nullable String> authVerifier
  ) {
    this(
      Map.of(
        appName,
        new TenantView(appName, rules, window, registry, wheels, detector, sessions, null, reloader, authVerifier)
      ),
      keyRedactor,
      identity
    );
  }

  /** Unified constructor backing both single-tenant and multi-tenant Worker deployments. */
  public ZetaWorkerEndpoint(Map<String, TenantView> tenants, KeyRedactor keyRedactor, WorkerIdentity identity) {
    if (tenants.isEmpty()) {
      throw new IllegalArgumentException("tenants must not be empty");
    }
    this.tenants = Collections.unmodifiableMap(new LinkedHashMap<>(tenants));
    this.soleTenant = this.tenants.size() == 1 ? this.tenants.values().iterator().next() : null;
    this.keyRedactor = keyRedactor;
    this.identity = identity;
  }

  /**
   * Returns the Worker summary (all tenants in multi-tenant mode when {@code app} is omitted), a
   * tenant summary with optional {@code approachingHot} preview, or one key's diagnostic view.
   *
   * <p>Uses Spring's {@link Nullable} so Actuator recognizes query parameters as optional.
   *
   * @param app        optional tenant name; required in multi-tenant mode for {@code key} or {@code candidates}
   * @param key        optional cache key; blank strings are rejected with HTTP 400
   * @param candidates optional approaching-hot preview limit in {@code [1, 200]}
   * @return diagnostic document
   */
  @ReadOperation
  public Map<String, Object> info(@Nullable String app, @Nullable String key, @Nullable Integer candidates) {
    if (candidates != null && (candidates < 1 || candidates > MAX_CANDIDATES)) {
      throw new InvalidEndpointRequestException(
        "candidates must be in [1, " + MAX_CANDIDATES + "]",
        "The 'candidates' parameter must be between 1 and " + MAX_CANDIDATES
      );
    }
    if (key != null && key.isBlank()) {
      throw new InvalidEndpointRequestException("key must not be blank", "The 'key' parameter must not be blank");
    }
    if (soleTenant == null && app == null) {
      if (key != null || candidates != null) {
        throw new InvalidEndpointRequestException(
          "app is required when querying key or candidates in multi-tenant mode",
          "The 'app' parameter is required in multi-tenant mode"
        );
      }
      return multiTenantSummary();
    }
    TenantView tenant = resolveTenant(app);
    return key != null ? keyState(tenant, key) : tenantSummary(tenant, candidates);
  }

  /**
   * Triggers a synchronous reload from the tenant's configured rules file.
   *
   * <p>Uses Spring's {@link Nullable} so Actuator recognizes parameters as optional.
   *
   * @param app   optional tenant name; required in multi-tenant mode
   * @param token optional shared auth token when token authentication is active for the tenant
   * @return reload outcome document
   */
  @WriteOperation
  public Map<String, Object> reload(@Nullable String app, @Nullable String token) {
    TenantView tenant = resolveTenant(app);
    if (!tenant.authVerifier().test(token)) {
      throw new InvalidEndpointRequestException("unauthorized", "valid auth token required");
    }
    RuleReloader.ReloadResult result = executeReload(tenant);
    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", tenant.appName());
    response.put("reloaded", result.reloaded());
    response.put("rulesHash", result.rulesHash());
    response.put("rulesCount", result.rulesCount());
    response.put("reloads", result.reloads());
    return response;
  }

  private static RuleReloader.ReloadResult executeReload(TenantView tenant) {
    RuleReloader reloader = tenant.reloader();
    if (reloader == null || reloader.sourcePath() == null) {
      throw new InvalidEndpointRequestException("not-configured", "no reloadable rules file is configured");
    }
    try {
      return reloader.reload();
    } catch (RuntimeException e) {
      String detail = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
      throw new InvalidEndpointRequestException("reload failed: " + detail, detail, e);
    }
  }

  private TenantView resolveTenant(@Nullable String app) {
    if (app == null) {
      if (soleTenant != null) {
        return soleTenant;
      }
      throw new InvalidEndpointRequestException(
        "app is required in multi-tenant mode",
        "The 'app' parameter is required in multi-tenant mode"
      );
    }
    if (app.isBlank()) {
      throw new InvalidEndpointRequestException("app must not be blank", "The 'app' parameter must not be blank");
    }
    TenantView tenant = tenants.get(app);
    if (tenant == null) {
      throw new InvalidEndpointRequestException("unknown app: " + app, "Unknown tenant '" + app + "'");
    }
    return tenant;
  }

  private Map<String, Object> multiTenantSummary() {
    Map<String, Object> info = new LinkedHashMap<>();
    WorkerState aggregateState = WorkerState.DRAINING;
    Map<String, Object> tenantViews = new LinkedHashMap<>(tenants.size());
    for (Map.Entry<String, TenantView> entry : tenants.entrySet()) {
      TenantView view = entry.getValue();
      WorkerLifecycle lc = view.lifecycle();
      WorkerState tenantState = lc == null ? WorkerState.ACTIVE : lc.state();
      if (tenantState.ordinal() < aggregateState.ordinal()) {
        aggregateState = tenantState;
      }
      tenantViews.put(entry.getKey(), tenantSummary(view, null));
    }
    info.put("state", aggregateState.name());
    Map<String, Object> identityView = new LinkedHashMap<>();
    identityView.put("nodeId", identity.nodeId());
    identityView.put("epoch", identity.epoch());
    info.put("identity", identityView);
    info.put("tenants", tenantViews);
    return info;
  }

  private Map<String, Object> tenantSummary(TenantView tenant, @Nullable Integer candidates) {
    long nowMonoMs = TimeSource.monotonicMillis();
    Map<String, Object> info = new LinkedHashMap<>();

    WorkerLifecycle lifecycle = tenant.lifecycle();
    Map<String, Object> lifecycleView = new LinkedHashMap<>();
    lifecycleView.put("state", lifecycle == null ? WorkerState.ACTIVE.name() : lifecycle.state().name());
    lifecycleView.put("warmupDurationMs", lifecycle == null ? 0L : lifecycle.warmupDurationMs());
    lifecycleView.put("warmupRemainingMs", lifecycle == null ? 0L : lifecycle.warmupRemainingMs());
    info.put("lifecycle", lifecycleView);

    Map<String, Object> identityView = new LinkedHashMap<>();
    identityView.put("nodeId", identity.nodeId());
    identityView.put("epoch", identity.epoch());
    identityView.put("appName", tenant.appName());
    info.put("identity", identityView);

    SessionRegistry sessions = tenant.sessions();
    Map<String, Object> sessionView = new LinkedHashMap<>();
    sessionView.put("active", sessions.size());
    sessionView.put("opened", sessions.opened());
    sessionView.put("dropped", sessions.dropped());
    info.put("sessions", sessionView);

    RuleResolver rules = tenant.rules();
    WindowGeometry window = tenant.window();
    RuleReloader reloader = tenant.reloader();
    Map<String, Object> detection = new LinkedHashMap<>();
    detection.put("window", window.windowMs() + "ms/" + window.alignedSlices());
    detection.put("minHotCount", rules.minHotCount());
    detection.put("rulesHash", rules.hash());
    detection.put("rulesReloads", rules.reloadCount());
    Path sourcePath = reloader == null ? null : reloader.sourcePath();
    detection.put("rulesFile", sourcePath == null ? null : sourcePath.toString());
    info.put("detection", detection);

    SlidingWindowDetector detector = tenant.detector();
    LongSupplier trafficWindowTotal = tenant.trafficWindowTotal();
    Map<String, Object> table = new LinkedHashMap<>();
    table.put("activeWindows", detector.activeWindows());
    table.put("rejectedNewKeys", detector.rejectedNewKeys());
    table.put("capacityEvictions", detector.capacityEvictions());
    table.put("windowTotal", trafficWindowTotal == null ? 0L : trafficWindowTotal.getAsLong());
    info.put("detector", table);

    HotKeyRegistry registry = tenant.registry();
    Map<String, Object> hot = new LinkedHashMap<>();
    hot.put("active", registry.size());
    hot.put("rejected", registry.rejected());
    info.put("hot", hot);

    Map<String, Object> cool = new LinkedHashMap<>();
    cool.put("scheduled", tenant.wheels().scheduledCount());
    info.put("cooling", cool);

    List<RuleBinding> bindings = rules.bindings();
    List<Map<String, Object>> ruleViews = new ArrayList<>(bindings.size());
    for (RuleBinding binding : bindings) {
      ruleViews.add(toRuleView(binding, window, nowMonoMs));
    }
    info.put("rules", ruleViews);

    if (candidates != null) {
      List<SlidingWindowDetector.ApproachingKey> approaching = detector.topApproaching(
        candidates,
        registry::isHot,
        rules::resolveRule,
        nowMonoMs
      );
      List<Map<String, Object>> approachingViews = new ArrayList<>(approaching.size());
      for (SlidingWindowDetector.ApproachingKey row : approaching) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("key", keyRedactor.redact(row.key()));
        view.put("rule", row.ruleId());
        view.put("windowSum", row.windowSum());
        view.put("hotCount", row.hotCount());
        view.put("ratio", row.ratio());
        approachingViews.add(view);
      }
      info.put("approachingHot", approachingViews);
    }
    return info;
  }

  private static Map<String, Object> toRuleView(RuleBinding binding, WindowGeometry window, long nowMonoMs) {
    HotKeyRule rule = binding.rule();
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("id", rule.id());
    view.put("effectiveHotQps", window.toEffectiveQps(rule.hotCount()));
    view.put("hotShare", rule.hasShare() ? rule.hotShare() : null);
    view.put("surgeRatio", rule.hasSurge() ? rule.surgeRatio() : null);
    view.put("windowTotal", binding.hasShare() ? binding.trafficSumAt(nowMonoMs) : null);
    view.put("matches", binding.matches());
    view.put("promotions", binding.promotions());
    view.put("aborts", binding.aborts());
    view.put("cools", binding.cools());
    return view;
  }

  private Map<String, Object> keyState(TenantView tenant, String key) {
    HotKeyRegistry registry = tenant.registry();
    HE entry = registry.entry(key);
    HotKeyRule rule = entry != null ? entry.rule() : tenant.rules().resolveRule(key);

    Map<String, Object> view = new LinkedHashMap<>();
    view.put("key", keyRedactor.redact(key));
    view.put("hot", entry != null);
    view.put("rule", rule.id());
    view.put("windowSum", tenant.detector().windowSum(key));
    if (entry == null) {
      view.put("promotedForMs", null);
      view.put("belowForMs", null);
      view.put("nextCheckInMs", null);
      view.put("promotedVersion", null);
      return view;
    }
    long belowSince = entry.belowSince();
    long nextCheckAt = entry.nextCheckAt();
    long now = TimeSource.monotonicMillis();
    Long nextCheckInMs = nextCheckAt == Long.MAX_VALUE ? null : nextCheckAt - now;
    view.put("promotedForMs", Math.max(0L, now - entry.promotedAt()));
    view.put("belowForMs", belowSince == HE.NOT_BELOW ? null : Math.max(0L, now - belowSince));
    view.put("nextCheckInMs", nextCheckInMs);
    view.put("promotedVersion", entry.version());
    return view;
  }
}
