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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import io.github.hyshmily.zeta.worker.detection.rule.ShadowTracker;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.lifecycle.WorkerLifecycle;
import io.github.hyshmily.zeta.worker.snapshot.HotspotReplayer;
import io.github.hyshmily.zeta.worker.snapshot.HotspotSnapshot;
import io.github.hyshmily.zeta.worker.snapshot.SnapshotStore;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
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
import org.springframework.boot.actuate.endpoint.annotation.Selector;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.lang.Nullable;

/**
 * Actuator {@code /actuator/zeta} endpoint on the Worker (id {@code zeta}): exposes identity,
 * session counts, window geometry, rule counters, shadow summary and live active-vs-shadow diffs,
 * redacted snapshot metadata and replay progress, optional approaching-hot preview, optional
 * per-key diagnostic state, live rule reloads, and authenticated runtime operations for
 * {@code rules} ({@code upsert}, {@code promote}, {@code discard}) and {@code snapshot}
 * ({@code export}, {@code import}, {@code replay}, {@code cancel}).
 *
 * <p>Per-key queries reject blank keys with HTTP 400 and redact keys when
 * {@code zeta.monitor.redact-keys=true}. {@code candidates} and shadow diff {@code limit} must be
 * in {@code [1, 200]} when set.
 */
@Internal
@Endpoint(id = "zeta")
public class ZetaWorkerEndpoint {

  /** Maximum number of approaching-hot candidates or shadow-diff sample keys returned. */
  public static final int MAX_CANDIDATES = 200;

  /** Maximum JSON payload size accepted by {@link #operate} (4 MiB). */
  public static final int MAX_PAYLOAD_BYTES = HotspotSnapshot.MAX_BYTES;

  private static final TypeReference<Map<String, Object>> JSON_MAP_TYPE = new TypeReference<>() {};
  private static final ObjectMapper PAYLOAD_MAPPER = new ObjectMapper();
  private static final int DEFAULT_SHADOW_LIMIT = 20;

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
    @org.jspecify.annotations.Nullable WorkerLifecycle lifecycle,
    @org.jspecify.annotations.Nullable ShadowTracker shadow,
    RuleResolver.@org.jspecify.annotations.Nullable RuleCompiler ruleCompiler,
    @org.jspecify.annotations.Nullable HotspotReplayer replayer
  ) {}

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
        new TenantView(
          appName,
          rules,
          window,
          registry,
          wheels,
          detector,
          sessions,
          null,
          reloader,
          authVerifier,
          null,
          null,
          null,
          null
        )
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
   * Reads a named diagnostic subsection under {@code /actuator/zeta/{section}}.
   *
   * <p>Supports {@code shadow} (active-vs-shadow live diff with redacted key samples) and
   * {@code snapshot} (redacted snapshot metadata and replay progress).
   */
  @ReadOperation
  public Map<String, Object> readSection(
    @Selector String section,
    @Nullable String app,
    @Nullable String ruleId,
    @Nullable Integer limit
  ) {
    return switch (section) {
      case "shadow" -> shadowDiff(resolveTenant(app), ruleId, limit);
      case "snapshot" -> snapshotStatus(resolveTenant(app));
      default -> throw new InvalidEndpointRequestException(
        "unknown section: " + section,
        "Unknown section '" + section + "'"
      );
    };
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
    TenantView tenant = requireAuthorizedTenant(app, token);
    RuleReloader.ReloadResult result = executeReload(tenant);
    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", tenant.appName());
    response.put("reloaded", result.reloaded());
    response.put("rulesHash", result.rulesHash());
    response.put("rulesCount", result.rulesCount());
    response.put("reloads", result.reloads());
    return response;
  }

  /**
   * Executes an authenticated write operation under {@code /actuator/zeta/{section}}.
   *
   * <p>Spring Boot Actuator's web handler binds JSON request bodies as {@code Map<String, String>},
   * so {@code payload} is passed as a JSON object string (capped at {@link #MAX_PAYLOAD_BYTES}
   * UTF-8 bytes) for {@code rules} {@code upsert} and {@code snapshot} {@code import}/{@code replay}.
   * Scalar operations accept top-level fields: {@code ruleId} and {@code replaceMatchingActive} for
   * {@code rules} {@code promote}/{@code discard}, and {@code includeEntries} for {@code snapshot}
   * {@code export} ({@code cancel} takes no payload).
   */
  @WriteOperation
  public Map<String, Object> operate(
    @Selector String section,
    @Nullable String app,
    @Nullable String token,
    @Nullable String action,
    @Nullable String ruleId,
    @Nullable Boolean replaceMatchingActive,
    @Nullable Boolean includeEntries,
    @Nullable String payload
  ) {
    TenantView tenant = requireAuthorizedTenant(app, token);
    Map<String, Object> parsedPayload = parseJsonPayload(payload);
    return switch (section) {
      case "rules" -> operateRules(tenant, action, ruleId, replaceMatchingActive, parsedPayload);
      case "snapshot" -> operateSnapshot(tenant, action, includeEntries, parsedPayload);
      default -> throw new InvalidEndpointRequestException(
        "unknown section: " + section,
        "Unknown section '" + section + "'"
      );
    };
  }

  private static @org.jspecify.annotations.Nullable Map<String, Object> parseJsonPayload(@Nullable String payload) {
    if (payload == null) {
      return null;
    }
    if (payload.isBlank()) {
      throw new InvalidEndpointRequestException(
        "payload must not be blank",
        "The 'payload' parameter must not be blank"
      );
    }
    if (payload.length() > MAX_PAYLOAD_BYTES) {
      throw payloadTooLarge();
    }
    byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
    if (bytes.length > MAX_PAYLOAD_BYTES) {
      throw payloadTooLarge();
    }
    try {
      Map<String, Object> parsed = PAYLOAD_MAPPER.readValue(bytes, JSON_MAP_TYPE);
      if (parsed == null) {
        throw new InvalidEndpointRequestException(
          "payload must be a JSON object",
          "The 'payload' must be a JSON object"
        );
      }
      return parsed;
    } catch (IOException e) {
      throw new InvalidEndpointRequestException(
        "invalid JSON payload: " + errorDetail(e),
        "The 'payload' parameter must be a valid JSON object",
        e
      );
    }
  }

  private static InvalidEndpointRequestException payloadTooLarge() {
    return new InvalidEndpointRequestException(
      "payload exceeds " + MAX_PAYLOAD_BYTES + " bytes",
      "The 'payload' parameter exceeds " + MAX_PAYLOAD_BYTES + " bytes"
    );
  }

  private static String errorDetail(Throwable error) {
    return error.getMessage() != null ? error.getMessage() : error.getClass().getSimpleName();
  }

  private TenantView requireAuthorizedTenant(@Nullable String app, @Nullable String token) {
    TenantView tenant = resolveTenant(app);
    if (!tenant.authVerifier().test(token)) {
      throw new InvalidEndpointRequestException("unauthorized", "valid auth token required");
    }
    return tenant;
  }

  private static Map<String, Object> operateRules(
    TenantView tenant,
    @Nullable String action,
    @Nullable String ruleId,
    @Nullable Boolean replaceMatchingActive,
    @Nullable Map<String, Object> payload
  ) {
    RuleResolver.RuleCompiler compiler = tenant.ruleCompiler();
    if (compiler == null) {
      throw new InvalidEndpointRequestException("not-configured", "runtime rule management is not configured");
    }
    if (action == null || action.isBlank()) {
      throw new InvalidEndpointRequestException("action is required", "The 'action' parameter is required");
    }
    RuleResolver rules = tenant.rules();
    RuleResolver.MutationResult result;
    try {
      result = switch (action) {
        case "upsert" -> {
          if (payload == null || payload.isEmpty()) {
            throw new IllegalArgumentException("payload is required for upsert");
          }
          yield rules.upsert(payload, compiler);
        }
        case "promote" -> rules.promote(ruleId, replaceMatchingActive == null || replaceMatchingActive);
        case "discard" -> rules.discard(ruleId);
        default -> throw new IllegalArgumentException("unknown action: " + action);
      };
    } catch (IllegalArgumentException | IllegalStateException e) {
      String detail = errorDetail(e);
      throw new InvalidEndpointRequestException(detail, detail, e);
    }
    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", tenant.appName());
    response.put("action", action);
    response.put("changed", result.changed());
    response.put("ruleId", result.ruleId());
    response.put("mode", result.mode().name());
    response.put("replacedActiveRuleIds", result.replacedActiveRuleIds());
    response.put("rulesHash", result.rulesHash());
    response.put("rulesCount", result.rulesCount());
    response.put("reloads", result.reloads());
    response.put("runtimeOverride", result.runtimeOverride());
    response.put("persisted", result.persisted());
    return response;
  }

  private static HotspotReplayer requireReplayer(TenantView tenant) {
    HotspotReplayer replayer = tenant.replayer();
    if (replayer == null) {
      throw new InvalidEndpointRequestException("not-configured", "snapshot admin is not configured");
    }
    return replayer;
  }

  /** Returns redacted snapshot metadata and active/last replay progress without emitting raw keys. */
  private static Map<String, Object> snapshotStatus(TenantView tenant) {
    HotspotReplayer replayer = requireReplayer(tenant);
    SnapshotStore store = replayer.store();
    HotspotSnapshot.Settings snap = replayer.settings();
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("appName", tenant.appName());
    view.put("enabled", store.isFileEnabled());
    view.put("path", store.isFileEnabled() ? store.filePath().toString() : null);
    view.put("fileExists", store.isFileEnabled() && store.fileExists());
    view.put("fileSizeBytes", store.isFileEnabled() ? store.fileSizeBytes() : 0L);
    view.put("exportIntervalMs", snap.exportIntervalMs());
    view.put("exportOnShutdown", snap.exportOnShutdown());
    view.put("replayOnStartup", snap.replayOnStartup());
    view.put("maxEntries", store.maxEntries());
    view.put("maxAgeMs", snap.maxAgeMs());
    view.put("replayRate", snap.replayRate());
    view.put("replayHoldMs", snap.replayHoldMs());
    view.put("lastExport", toExportView(store.lastExport()));
    view.put("replayActive", replayer.isActive());
    view.put("replayQueued", replayer.queued());
    view.put("replayHolding", tenant.registry().replayHoldCount());
    view.put("lastReplay", toReplayView(replayer.status()));
    return view;
  }

  private static Map<String, Object> operateSnapshot(
    TenantView tenant,
    @Nullable String action,
    @Nullable Boolean includeEntries,
    @Nullable Map<String, Object> payload
  ) {
    HotspotReplayer replayer = requireReplayer(tenant);
    try {
      if (action == null || action.isBlank()) {
        throw new IllegalArgumentException("action is required (export, import, replay, cancel)");
      }
      return switch (action.trim()) {
        case "export" -> exportSnapshot(tenant.appName(), replayer.store(), includeEntries);
        case "import" -> importSnapshot(tenant.appName(), replayer, payload);
        case "replay" -> replaySnapshot(tenant.appName(), replayer, payload);
        case "cancel" -> cancelSnapshot(tenant.appName(), replayer);
        default -> throw new IllegalArgumentException(
          "Unsupported snapshot action '" + action + "' (expected export, import, replay, or cancel)"
        );
      };
    } catch (RuntimeException e) {
      String detail = errorDetail(e);
      throw new InvalidEndpointRequestException("snapshot failed: " + detail, detail, e);
    }
  }

  private static Map<String, Object> exportSnapshot(
    String appName,
    SnapshotStore store,
    @Nullable Boolean includeEntries
  ) {
    HotspotSnapshot snapshot = store.exportToFile(false);
    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", appName);
    response.put("action", "export");
    response.put("persisted", store.isFileEnabled());
    response.put("path", store.isFileEnabled() ? store.filePath().toString() : null);
    response.put("version", snapshot.version());
    response.put("workerId", snapshot.workerId());
    response.put("epoch", snapshot.epoch());
    response.put("exportedAtMs", snapshot.exportedAtMs());
    response.put("windowMs", snapshot.windowMs());
    response.put("entryCount", snapshot.entries().size());
    if (Boolean.TRUE.equals(includeEntries)) {
      response.put("snapshot", snapshot);
    }
    return response;
  }

  private static Map<String, Object> importSnapshot(
    String appName,
    HotspotReplayer replayer,
    @Nullable Map<String, Object> payload
  ) {
    if (payload == null || !payload.containsKey("snapshot")) {
      throw new IllegalArgumentException("payload.snapshot is required for action=import");
    }
    SnapshotStore store = replayer.store();
    HotspotReplayer.ReplayOptions options = HotspotReplayer.ReplayOptions.fromPayload(payload);
    boolean triggerReplay = booleanOption(payload, "replay", false);
    int parseLimit = snapshotParseLimit(store, options, triggerReplay);
    HotspotSnapshot snapshot = store.parseAndValidate(payload.get("snapshot"), parseLimit);
    boolean persisted = store.saveImported(snapshot);

    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", appName);
    response.put("action", "import");
    response.put("persisted", persisted);
    response.put("path", persisted ? store.filePath().toString() : null);
    response.put("entryCount", snapshot.entries().size());
    response.put("exportedAtMs", snapshot.exportedAtMs());
    response.put("replayed", triggerReplay);
    if (triggerReplay) {
      response.put("replay", toStartView(replayer.startReplay(snapshot, options)));
    }
    return response;
  }

  private static Map<String, Object> replaySnapshot(
    String appName,
    HotspotReplayer replayer,
    @Nullable Map<String, Object> payload
  ) {
    SnapshotStore store = replayer.store();
    HotspotReplayer.ReplayOptions options = HotspotReplayer.ReplayOptions.fromPayload(payload);
    int parseLimit = snapshotParseLimit(store, options, true);
    HotspotSnapshot snapshot;
    if (payload != null && payload.containsKey("snapshot")) {
      snapshot = store.parseAndValidate(payload.get("snapshot"), parseLimit);
    } else {
      snapshot = store.readFromFile(parseLimit);
      if (snapshot == null) {
        throw new IllegalArgumentException("No snapshot file found at " + store.filePath());
      }
    }

    HotspotReplayer.StartResult result = replayer.startReplay(snapshot, options);
    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", appName);
    response.put("action", "replay");
    response.putAll(toStartView(result));
    return response;
  }

  private static Map<String, Object> cancelSnapshot(String appName, HotspotReplayer replayer) {
    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", appName);
    response.put("action", "cancel");
    response.put("cancelled", replayer.cancel());
    return response;
  }

  private static int snapshotParseLimit(SnapshotStore store, HotspotReplayer.ReplayOptions options, boolean forReplay) {
    if (forReplay && options.clusterNodes() != null && !options.clusterNodes().isEmpty()) {
      return HotspotReplayer.MAX_ENTRIES;
    }
    return options.maxEntries() != null ? options.maxEntries() : store.maxEntries();
  }

  private static boolean booleanOption(Map<String, Object> payload, String key, boolean fallback) {
    Object raw = payload.get(key);
    if (raw == null) {
      return fallback;
    }
    if (raw instanceof Boolean value) {
      return value;
    }
    if (raw instanceof String text && ("true".equalsIgnoreCase(text) || "false".equalsIgnoreCase(text))) {
      return Boolean.parseBoolean(text);
    }
    throw new IllegalArgumentException("payload." + key + " must be a boolean");
  }

  private static @org.jspecify.annotations.Nullable Map<String, Object> toExportView(
    SnapshotStore.@org.jspecify.annotations.Nullable ExportStatus status
  ) {
    if (status == null) {
      return null;
    }
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("outcome", status.outcome());
    view.put("entries", status.entries());
    view.put("exportedAtMs", status.exportedAtMs());
    view.put("persisted", status.persisted());
    view.put("error", status.error());
    return view;
  }

  private static @org.jspecify.annotations.Nullable Map<String, Object> toReplayView(
    HotspotReplayer.@org.jspecify.annotations.Nullable ReplaySummary summary
  ) {
    if (summary == null) {
      return null;
    }
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("id", summary.id());
    view.put("state", summary.state());
    view.put("reason", summary.reason());
    view.put("totalCandidates", summary.totalCandidates());
    view.put("promoted", summary.promoted());
    view.put("alreadyHot", summary.alreadyHot());
    view.put("unowned", summary.unowned());
    view.put("filtered", summary.filtered());
    view.put("unsubscribed", summary.unsubscribed());
    view.put("capacity", summary.capacity());
    view.put("stale", summary.stale());
    view.put("startedAtMs", summary.startedAtMs());
    view.put("finishedAtMs", summary.finishedAtMs());
    return view;
  }

  private static Map<String, Object> toStartView(HotspotReplayer.StartResult result) {
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("id", result.id());
    view.put("started", result.started());
    view.put("queued", result.queued());
    view.put("filtered", result.filtered());
    view.put("unsubscribed", result.unsubscribed());
    view.put("unowned", result.unowned());
    view.put("capacitySkipped", result.capacitySkipped());
    view.put("keysPerSecond", result.keysPerSecond());
    view.put("holdMs", result.holdMs());
    view.put("maxAgeMs", result.maxAgeMs());
    return view;
  }

  private static RuleReloader.ReloadResult executeReload(TenantView tenant) {
    RuleReloader reloader = tenant.reloader();
    if (reloader == null || reloader.sourcePath() == null) {
      throw new InvalidEndpointRequestException("not-configured", "no reloadable rules file is configured");
    }
    try {
      return reloader.reload();
    } catch (RuntimeException e) {
      String detail = errorDetail(e);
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

  private Map<String, Object> shadowDiff(TenantView tenant, @Nullable String ruleId, @Nullable Integer limit) {
    int sampleLimit = limit == null ? DEFAULT_SHADOW_LIMIT : limit;
    if (sampleLimit < 1 || sampleLimit > MAX_CANDIDATES) {
      throw new InvalidEndpointRequestException(
        "limit must be in [1, " + MAX_CANDIDATES + "]",
        "The 'limit' parameter must be between 1 and " + MAX_CANDIDATES
      );
    }
    RuleResolver rules = tenant.rules();
    List<RuleBinding> targets;
    if (ruleId != null) {
      if (ruleId.isBlank()) {
        throw new InvalidEndpointRequestException(
          "ruleId must not be blank",
          "The 'ruleId' parameter must not be blank"
        );
      }
      RuleBinding binding = rules.binding(ruleId);
      if (binding == null || !binding.isShadow()) {
        throw new InvalidEndpointRequestException(
          "unknown shadow rule: " + ruleId,
          "Unknown shadow rule '" + ruleId + "'"
        );
      }
      targets = List.of(binding);
    } else {
      targets = rules.shadowBindings();
    }

    Map<String, DiffBucket> buckets = new LinkedHashMap<>(targets.size());
    for (RuleBinding binding : targets) {
      buckets.put(binding.rule().id(), new DiffBucket(binding));
    }

    HotKeyRegistry registry = tenant.registry();
    ShadowTracker shadow = tenant.shadow();
    int totalBothHot = 0;
    int totalShadowOnly = 0;
    int totalActiveOnly = 0;
    List<String> totalShadowOnlySample = new ArrayList<>();
    List<String> totalActiveOnlySample = new ArrayList<>();

    if (!buckets.isEmpty()) {
      if (shadow != null) {
        shadow.forEachHot((key, hotRuleId) -> {
          DiffBucket bucket = buckets.get(hotRuleId);
          if (bucket == null) {
            return;
          }
          if (registry.isHot(key)) {
            bucket.bothHotCount++;
          } else {
            bucket.shadowOnlyCount++;
            addSample(bucket.shadowOnlySample, key, sampleLimit);
          }
        });
      }
      for (HE entry : registry.hotEntries()) {
        String hotKey = entry.key();
        RuleBinding candidate = rules.resolveShadowReadOnly(hotKey);
        if (candidate == null) {
          continue;
        }
        DiffBucket bucket = buckets.get(candidate.rule().id());
        if (bucket == null) {
          continue;
        }
        if (shadow == null || !candidate.rule().id().equals(shadow.hotRuleId(hotKey))) {
          bucket.activeOnlyCount++;
          addSample(bucket.activeOnlySample, hotKey, sampleLimit);
        }
      }
    }

    long nowMonoMs = TimeSource.monotonicMillis();
    WindowGeometry window = tenant.window();
    List<Map<String, Object>> ruleDiffs = new ArrayList<>(buckets.size());
    for (DiffBucket bucket : buckets.values()) {
      totalBothHot += bucket.bothHotCount;
      totalShadowOnly += bucket.shadowOnlyCount;
      totalActiveOnly += bucket.activeOnlyCount;
      appendCapped(totalShadowOnlySample, bucket.shadowOnlySample, sampleLimit);
      appendCapped(totalActiveOnlySample, bucket.activeOnlySample, sampleLimit);
      RuleBinding binding = bucket.binding;
      HotKeyRule rule = binding.rule();
      Map<String, Object> row = new LinkedHashMap<>();
      row.put("id", rule.id());
      row.put("bothHotCount", bucket.bothHotCount);
      row.put("shadowOnlyCount", bucket.shadowOnlyCount);
      row.put("activeOnlyCount", bucket.activeOnlyCount);
      row.put("shadowOnlySample", bucket.shadowOnlySample);
      row.put("activeOnlySample", bucket.activeOnlySample);
      row.put("shadowActive", shadow == null ? 0 : shadow.activeCount(rule.id()));
      row.put("effectiveHotQps", window.toEffectiveQps(rule.hotCount()));
      row.put("hotShare", rule.hasShare() ? rule.hotShare() : null);
      row.put("surgeRatio", rule.hasSurge() ? rule.surgeRatio() : null);
      row.put("windowTotal", binding.hasShare() ? binding.trafficSumAt(nowMonoMs) : null);
      row.put("matches", binding.matches());
      row.put("promotions", binding.promotions());
      row.put("cools", binding.cools());
      ruleDiffs.add(row);
    }

    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", tenant.appName());
    response.put("rulesHash", rules.hash());
    response.put("runtimeOverride", rules.isRuntimeOverride());
    response.put("bothHotCount", totalBothHot);
    response.put("shadowOnlyCount", totalShadowOnly);
    response.put("activeOnlyCount", totalActiveOnly);
    response.put("shadowOnlySample", totalShadowOnlySample);
    response.put("activeOnlySample", totalActiveOnlySample);
    response.put("rules", ruleDiffs);
    return response;
  }

  private void addSample(List<String> target, String key, int limit) {
    if (target.size() < limit) {
      target.add(keyRedactor.redact(key));
    }
  }

  private static void appendCapped(List<String> target, List<String> source, int limit) {
    int remaining = limit - target.size();
    if (remaining > 0 && !source.isEmpty()) {
      target.addAll(source.size() <= remaining ? source : source.subList(0, remaining));
    }
  }

  private static final class DiffBucket {

    final List<String> shadowOnlySample = new ArrayList<>();
    final List<String> activeOnlySample = new ArrayList<>();
    final RuleBinding binding;
    int shadowOnlyCount;
    int activeOnlyCount;
    int bothHotCount;

    DiffBucket(RuleBinding binding) {
      this.binding = binding;
    }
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
    identityView.put("group", identity.group());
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
    identityView.put("group", identity.group());
    identityView.put("appName", tenant.appName());
    info.put("identity", identityView);

    SessionRegistry sessions = tenant.sessions();
    SessionRegistry.SubscriptionStats stats = sessions.subscriptionStats();
    Map<String, Object> sessionView = new LinkedHashMap<>();
    sessionView.put("active", sessions.size());
    sessionView.put("opened", sessions.opened());
    sessionView.put("dropped", sessions.dropped());
    sessionView.put("buckets", stats.buckets());
    sessionView.put("wildcardSessions", stats.wildcardSessions());
    sessionView.put("prefixSessions", stats.prefixSessions());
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
    detection.put("runtimeOverride", rules.isRuntimeOverride());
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

    ShadowTracker shadowTracker = tenant.shadow();
    Map<String, Object> shadow = new LinkedHashMap<>();
    shadow.put("rules", rules.shadowRuleCount());
    shadow.put("active", shadowTracker == null ? 0 : shadowTracker.activeCount());
    shadow.put("capacity", shadowTracker == null ? 0 : shadowTracker.capacity());
    shadow.put("rejected", shadowTracker == null ? 0L : shadowTracker.rejected());
    info.put("shadow", shadow);

    Map<String, Object> cool = new LinkedHashMap<>();
    cool.put("scheduled", tenant.wheels().scheduledCount());
    info.put("cooling", cool);

    List<RuleBinding> bindings = rules.bindings();
    List<Map<String, Object>> ruleViews = new ArrayList<>(bindings.size());
    for (RuleBinding binding : bindings) {
      ruleViews.add(toRuleView(binding, window, shadowTracker, nowMonoMs));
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

  private static Map<String, Object> toRuleView(
    RuleBinding binding,
    WindowGeometry window,
    @org.jspecify.annotations.Nullable ShadowTracker shadowTracker,
    long nowMonoMs
  ) {
    HotKeyRule rule = binding.rule();
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("id", rule.id());
    view.put("mode", rule.mode().name());
    view.put("effectiveHotQps", window.toEffectiveQps(rule.hotCount()));
    view.put("hotShare", rule.hasShare() ? rule.hotShare() : null);
    view.put("surgeRatio", rule.hasSurge() ? rule.surgeRatio() : null);
    view.put("windowTotal", binding.hasShare() ? binding.trafficSumAt(nowMonoMs) : null);
    view.put(
      "shadowActive",
      rule.isShadow() ? (shadowTracker == null ? 0 : shadowTracker.activeCount(rule.id())) : null
    );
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
    ShadowTracker shadow = tenant.shadow();
    String hotShadowRule = shadow == null ? null : shadow.hotRuleId(key);
    String shadowRule = hotShadowRule;
    if (shadowRule == null) {
      RuleBinding candidate = tenant.rules().resolveShadowReadOnly(key);
      shadowRule = candidate == null ? null : candidate.rule().id();
    }

    Map<String, Object> view = new LinkedHashMap<>();
    view.put("key", keyRedactor.redact(key));
    view.put("hot", entry != null);
    view.put("rule", rule.id());
    view.put("shadowHot", hotShadowRule != null);
    view.put("shadowRule", shadowRule);
    view.put("windowSum", tenant.detector().windowSum(key));
    if (entry == null) {
      view.put("replayHold", false);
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
    view.put("replayHold", entry.isReplayHold());
    view.put("promotedForMs", Math.max(0L, now - entry.promotedAt()));
    view.put("belowForMs", belowSince == HE.NOT_BELOW ? null : Math.max(0L, now - belowSince));
    view.put("nextCheckInMs", nextCheckInMs);
    view.put("promotedVersion", entry.version());
    return view;
  }
}
