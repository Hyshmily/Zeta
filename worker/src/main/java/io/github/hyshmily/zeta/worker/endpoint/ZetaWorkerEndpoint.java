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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.lang.Nullable;

/**
 * Actuator {@code /actuator/zeta} endpoint on the Worker (id {@code zeta}): exposes identity,
 * session counts, window geometry, rule counters, optional per-key diagnostic state, and live rule
 * reloads.
 *
 * <p>Per-key queries reject blank keys with HTTP 400 and redact keys when
 * {@code zeta.monitor.redact-keys=true}.
 */
@Internal
@Endpoint(id = "zeta")
public class ZetaWorkerEndpoint {

  private final Predicate<@org.jspecify.annotations.Nullable String> authVerifier;
  private final @org.jspecify.annotations.Nullable RuleReloader reloader;
  private final SlidingWindowDetector detector;
  private final SessionRegistry sessions;
  private final KeyRedactor keyRedactor;
  private final HotKeyRegistry registry;
  private final WorkerIdentity identity;
  private final WindowGeometry window;
  private final CoolingWheels wheels;
  private final RuleResolver rules;
  private final String appName;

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
    this.rules = rules;
    this.window = window;
    this.registry = registry;
    this.wheels = wheels;
    this.detector = detector;
    this.keyRedactor = keyRedactor;
    this.identity = identity;
    this.appName = appName;
    this.sessions = sessions;
    this.reloader = reloader;
    this.authVerifier = authVerifier;
  }

  /**
   * Returns the Worker summary, or one key's diagnostic view when {@code key} is provided.
   *
   * <p>Uses Spring's {@link Nullable} so Actuator recognizes {@code key} as optional.
   *
   * @param key optional cache key; blank strings are rejected with HTTP 400
   * @return diagnostic document
   */
  @ReadOperation
  public Map<String, Object> info(@Nullable String key) {
    if (key == null) {
      return summary();
    }
    if (key.isBlank()) {
      throw new InvalidEndpointRequestException("key must not be blank", "The 'key' parameter must not be blank");
    }
    return keyState(key);
  }

  /**
   * Triggers a synchronous reload from the configured rules file.
   *
   * <p>Uses Spring's {@link Nullable} so Actuator recognizes {@code token} as optional.
   *
   * @param token optional shared auth token when cluster token authentication is active
   * @return reload outcome document
   */
  @WriteOperation
  public Map<String, Object> reload(@Nullable String token) {
    if (!authVerifier.test(token)) {
      throw new InvalidEndpointRequestException("unauthorized", "valid auth token required");
    }
    if (reloader == null || reloader.sourcePath() == null) {
      throw new InvalidEndpointRequestException("not-configured", "no reloadable rules file is configured");
    }
    RuleReloader.ReloadResult result;
    try {
      result = reloader.reload();
    } catch (RuntimeException e) {
      String detail = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
      throw new InvalidEndpointRequestException("reload failed: " + detail, detail, e);
    }
    Map<String, Object> response = new LinkedHashMap<>();
    response.put("reloaded", result.reloaded());
    response.put("rulesHash", result.rulesHash());
    response.put("rulesCount", result.rulesCount());
    response.put("reloads", result.reloads());
    return response;
  }

  private Map<String, Object> summary() {
    Map<String, Object> info = new LinkedHashMap<>();

    Map<String, Object> identityView = new LinkedHashMap<>();
    identityView.put("nodeId", identity.nodeId());
    identityView.put("epoch", identity.epoch());
    identityView.put("appName", appName);
    info.put("identity", identityView);

    Map<String, Object> sessionView = new LinkedHashMap<>();
    sessionView.put("active", sessions.size());
    sessionView.put("opened", sessions.opened());
    sessionView.put("dropped", sessions.dropped());
    info.put("sessions", sessionView);

    Map<String, Object> detection = new LinkedHashMap<>();
    detection.put("window", window.windowMs() + "ms/" + window.alignedSlices());
    detection.put("minHotCount", rules.minHotCount());
    detection.put("rulesHash", rules.hash());
    detection.put("rulesReloads", rules.reloadCount());
    Path sourcePath = reloader == null ? null : reloader.sourcePath();
    detection.put("rulesFile", sourcePath == null ? null : sourcePath.toString());
    info.put("detection", detection);

    Map<String, Object> table = new LinkedHashMap<>();
    table.put("activeWindows", detector.activeWindows());
    table.put("rejectedNewKeys", detector.rejectedNewKeys());
    table.put("capacityEvictions", detector.capacityEvictions());
    info.put("detector", table);

    Map<String, Object> hot = new LinkedHashMap<>();
    hot.put("active", registry.size());
    hot.put("rejected", registry.rejected());
    info.put("hot", hot);

    Map<String, Object> cool = new LinkedHashMap<>();
    cool.put("scheduled", wheels.scheduledCount());
    info.put("cooling", cool);

    List<RuleBinding> bindings = rules.bindings();
    List<Map<String, Object>> ruleViews = new ArrayList<>(bindings.size());
    for (RuleBinding binding : bindings) {
      ruleViews.add(toRuleView(binding));
    }
    info.put("rules", ruleViews);
    return info;
  }

  private Map<String, Object> toRuleView(RuleBinding binding) {
    HotKeyRule rule = binding.rule();
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("id", rule.id());
    view.put("effectiveHotQps", window.toEffectiveQps(rule.hotCount()));
    view.put("hotShare", rule.hasShare() ? rule.hotShare() : null);
    view.put("matches", binding.matches());
    view.put("promotions", binding.promotions());
    view.put("aborts", binding.aborts());
    view.put("cools", binding.cools());
    return view;
  }

  private Map<String, Object> keyState(String key) {
    HE entry = registry.entry(key);
    HotKeyRule rule = entry != null ? entry.rule() : rules.resolveRule(key);

    Map<String, Object> view = new LinkedHashMap<>();
    view.put("key", keyRedactor.redact(key));
    view.put("hot", entry != null);
    view.put("rule", rule.id());
    view.put("windowSum", detector.windowSum(key));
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
