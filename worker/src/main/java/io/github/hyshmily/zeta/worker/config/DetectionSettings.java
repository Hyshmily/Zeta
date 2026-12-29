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

import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleMode;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.convert.DurationStyle;

/**
 * Validated detection configuration resolved once at startup into runtime geometry, rule snapshot,
 * capacity limits, and internal scheduler parameters.
 *
 * <p>Thresholds are converted from QPS to window counts against the effective aligned window
 * ({@link WindowGeometry#windowMs()}). Cooling mode is inferred from the rule block: setting
 * {@code cool-after} selects fixed-expire cooling and cannot be combined with {@code cool-qps} or
 * {@code cool-for}; otherwise low-QPS cooling is selected.
 *
 * @param enabled                   whether the pipeline evaluates reports
 * @param window                    aligned window geometry shared by all rules
 * @param ruleSet                   immutable ordered rule snapshot
 * @param maxTrackedKeys            resolved sliding-window cap ({@code 0} means unlimited)
 * @param retentionMs               idle-window reclamation threshold
 * @param sweepIntervalMs           periodic window-reclamation and timer-repair cadence
 * @param coolingThreads            number of striped cool-down wheels (power of two)
 * @param maxHotKeys                 HOT seat capacity
 * @param maxHotBroadcastsPerSecond  HOT lane sustained send rate
 * @param maxCoolBroadcastsPerSecond COOL lane sustained send rate
 * @param warmupDurationMs           join warm-up duration in milliseconds ({@code 0} disables warm-up)
 */
@Slf4j
public record DetectionSettings(
  boolean enabled,
  WindowGeometry window,
  RuleSet ruleSet,
  long maxTrackedKeys,
  long retentionMs,
  long sweepIntervalMs,
  int coolingThreads,
  int maxHotKeys,
  int maxHotBroadcastsPerSecond,
  int maxCoolBroadcastsPerSecond,
  long warmupDurationMs
) {
  /** Internal slice count every window shares (power-of-two divisor of the default 1000ms window). */
  public static final int INTERNAL_SLICES = 8;

  /** Floor for idle-window reclamation threshold. */
  public static final long MIN_RETENTION_MS = 15_000L;

  /** Fixed repair-sweep cadence. */
  public static final long SWEEP_INTERVAL_MS = 15_000L;

  /** Default minimum auto-sized tracked-key cap. */
  static final long AUTO_MIN_TRACKED_KEYS = 10_000L;

  /** Default maximum auto-sized tracked-key cap. */
  static final long AUTO_MAX_TRACKED_KEYS = 1_000_000L;

  /** Internal broadcast burst limits and queue residency ceiling. */
  public static final int HOT_BURST = 8;
  public static final int COOL_BURST = 32;
  public static final int MIN_QUEUE_CAPACITY = 10_000;
  public static final long MAX_DECISION_AGE_MS = 30_000L;

  private static final String DEFAULT_RULE_ID = "defaults";
  private static final String REGEX_PREFIX = "regex:";
  private static final long MIN_COOL_AFTER_MS = 1_000L;

  /**
   * Validates {@code properties} in one pass and resolves all derived settings.
   *
   * @param properties bound Worker configuration
   * @return resolved detection settings
   * @throws IllegalStateException listing every validation violation
   */
  public static DetectionSettings of(WorkerProperties properties) {
    return of(properties, true);
  }

  static DetectionSettings of(WorkerProperties properties, boolean emitWarnings) {
    return new Validator(properties, emitWarnings).validate();
  }

  /**
   * Merges a {@link WorkerProperties.TenantSpec} override block onto top-level {@code base}
   * properties without mutating either input, then validates and resolves the tenant settings.
   *
   * @param tenant tenant identifier (must match {@code ^[A-Za-z0-9_-]+$})
   * @param base   top-level Worker properties supplying inherited defaults
   * @param spec   per-tenant overrides
   * @return resolved detection settings for {@code tenant}
   * @throws IllegalStateException if the tenant key or merged settings are invalid
   */
  public static DetectionSettings ofTenant(String tenant, WorkerProperties base, WorkerProperties.TenantSpec spec) {
    return ofTenant(tenant, base, spec, true);
  }

  static DetectionSettings ofTenant(
    String tenant,
    WorkerProperties base,
    WorkerProperties.TenantSpec spec,
    boolean emitWarnings
  ) {
    validateTenantKey(tenant);
    WorkerProperties merged = new WorkerProperties();
    merged.setEnabled(base.isEnabled());
    merged.setNodeId(base.getNodeId());
    merged.setEpochFile(base.getEpochFile());
    merged.setRulesFile(spec.getRulesFile() != null ? spec.getRulesFile() : "");
    merged.setMaxTrackedKeys(spec.getMaxTrackedKeys() != null ? spec.getMaxTrackedKeys() : base.getMaxTrackedKeys());
    merged.setMaxHotKeys(spec.getMaxHotKeys() != null ? spec.getMaxHotKeys() : base.getMaxHotKeys());
    merged.setDetectionEnabled(
      spec.getDetectionEnabled() != null ? spec.getDetectionEnabled() : base.isDetectionEnabled()
    );
    merged.setWindow(spec.getWindow() != null ? spec.getWindow() : base.getWindow());
    merged.setWarmupDuration(spec.getWarmupDuration() != null ? spec.getWarmupDuration() : base.getWarmupDuration());
    merged.setHeartbeatInterval(base.getHeartbeatInterval());
    merged.setShutdownDrainDelay(base.getShutdownDrainDelay());

    WorkerProperties.BroadcastRate rate =
      spec.getBroadcastRate() != null ? spec.getBroadcastRate() : base.getBroadcastRate();
    merged.getBroadcastRate().setHot(rate.getHot());
    merged.getBroadcastRate().setCool(rate.getCool());

    mergeDefaults(base.getDefaults(), spec.getDefaults(), merged.getDefaults());
    merged.setRules(effectiveRules(base, spec));
    return of(merged, emitWarnings);
  }

  /** Returns a snapshot copy of the effective inline/inherited defaults for startup-baseline fallback. */
  static WorkerProperties.RuleDefaults effectiveDefaults(
    WorkerProperties base,
    WorkerProperties.@Nullable TenantSpec spec
  ) {
    WorkerProperties.RuleDefaults copy = new WorkerProperties.RuleDefaults();
    mergeDefaults(base.getDefaults(), spec == null ? null : spec.getDefaults(), copy);
    return copy;
  }

  /** Returns a snapshot copy of the effective inline/inherited explicit rules for startup-baseline fallback. */
  static List<WorkerProperties.RuleSpec> effectiveRules(
    WorkerProperties base,
    WorkerProperties.@Nullable TenantSpec spec
  ) {
    List<WorkerProperties.RuleSpec> source =
      spec != null && spec.getRules() != null ? spec.getRules() : base.getRules();
    return source == null ? List.of() : new ArrayList<>(source);
  }

  /** Validates that a tenant key is non-blank and matches {@code ^[A-Za-z0-9_-]+$}. */
  static void validateTenantKey(String tenant) {
    if (tenant == null || tenant.isBlank() || !WorkerProperties.TENANT_KEY_PATTERN.matcher(tenant).matches()) {
      throw new IllegalStateException(
        "Invalid zeta.worker.tenants key '" + tenant + "': must be non-blank and match ^[A-Za-z0-9_-]+$"
      );
    }
  }

  private static void mergeDefaults(
    WorkerProperties.RuleDefaults base,
    WorkerProperties.@Nullable RuleDefaults override,
    WorkerProperties.RuleDefaults target
  ) {
    if (override == null) {
      target.setHotQps(base.getHotQps());
      target.setHotShare(base.getHotShare());
      target.setSurgeRatio(base.getSurgeRatio());
      target.setCoolQps(base.getCoolQps());
      target.setCoolFor(base.getCoolFor());
      target.setCoolAfter(base.getCoolAfter());
      return;
    }
    target.setHotQps(override.getHotQps() != null ? override.getHotQps() : base.getHotQps());
    target.setHotShare(override.getHotShare() != null ? override.getHotShare() : base.getHotShare());
    target.setSurgeRatio(override.getSurgeRatio() != null ? override.getSurgeRatio() : base.getSurgeRatio());
    if (override.getCoolAfter() != null) {
      target.setCoolAfter(override.getCoolAfter());
      target.setCoolQps(override.getCoolQps());
      target.setCoolFor(override.getCoolFor());
    } else if (override.getCoolQps() != null || override.getCoolFor() != null) {
      boolean inheritLowQps = base.getCoolAfter() == null;
      target.setCoolQps(
        override.getCoolQps() != null ? override.getCoolQps() : inheritLowQps ? base.getCoolQps() : null
      );
      target.setCoolFor(
        override.getCoolFor() != null ? override.getCoolFor() : inheritLowQps ? base.getCoolFor() : null
      );
      target.setCoolAfter(null);
    } else {
      target.setCoolQps(base.getCoolQps());
      target.setCoolFor(base.getCoolFor());
      target.setCoolAfter(base.getCoolAfter());
    }
  }

  /** Returns a copy of these settings carrying {@code ruleSet}. */
  DetectionSettings withRuleSet(RuleSet ruleSet) {
    return new DetectionSettings(
      enabled,
      window,
      ruleSet,
      maxTrackedKeys,
      retentionMs,
      sweepIntervalMs,
      coolingThreads,
      maxHotKeys,
      maxHotBroadcastsPerSecond,
      maxCoolBroadcastsPerSecond,
      warmupDurationMs
    );
  }

  /**
   * Validates and resolves a rule set against {@code window}. Shared by startup validation and
   * runtime rule reloads so both enforce one boundary contract.
   *
   * @param window   aligned window geometry shared by all rules
   * @param defaults default rule specification
   * @param rules    ordered explicit rule specifications
   * @return immutable resolved rule set
   * @throws IllegalStateException listing every validation violation
   */
  public static RuleSet resolveRuleSet(
    WindowGeometry window,
    WorkerProperties.RuleDefaults defaults,
    List<WorkerProperties.RuleSpec> rules
  ) {
    return resolveRuleSet(window, defaults, rules, true);
  }

  static RuleSet resolveRuleSet(
    WindowGeometry window,
    WorkerProperties.RuleDefaults defaults,
    List<WorkerProperties.RuleSpec> rules,
    boolean emitWarnings
  ) {
    return new Validator(window, emitWarnings).validateRules(defaults, rules);
  }

  /**
   * Validates and resolves one explicit rule against {@code window}. Shared by Actuator upserts so
   * YAML startup, file reloads, and runtime mutations enforce one validation boundary.
   *
   * @param window aligned window geometry
   * @param spec   explicit rule specification requiring a non-blank {@code id}
   * @param order  declaration tiebreaker order
   * @return validated immutable rule
   * @throws IllegalStateException listing every validation violation
   */
  public static HotKeyRule resolveSingleRule(WindowGeometry window, WorkerProperties.RuleSpec spec, int order) {
    return new Validator(window, false).validateSingleRule(spec, order);
  }

  /**
   * Parses an untyped Actuator rule payload into a {@link WorkerProperties.RuleSpec}, rejecting
   * unknown keys and invalid scalar types.
   *
   * @param payload external rule map (accepts kebab-case or camelCase field names)
   * @return populated rule specification ready for {@link #resolveSingleRule}
   * @throws IllegalArgumentException when a field is unknown or malformed
   */
  public static WorkerProperties.RuleSpec parseRuleSpec(Map<String, Object> payload) {
    if (payload == null || payload.isEmpty()) {
      throw new IllegalArgumentException("rule payload must not be empty");
    }
    WorkerProperties.RuleSpec spec = new WorkerProperties.RuleSpec();
    spec.setMode(RuleMode.SHADOW);
    for (Map.Entry<String, Object> entry : payload.entrySet()) {
      String key = entry.getKey();
      Object value = entry.getValue();
      switch (key) {
        case "id" -> spec.setId(requireString(key, value));
        case "match" -> spec.setMatch(requireString(key, value));
        case "priority" -> {
          if (value != null) {
            spec.setPriority(requireInt(key, value));
          }
        }
        case "hot-qps", "hotQps" -> spec.setHotQps(value == null ? null : requireInt(key, value));
        case "hot-share", "hotShare" -> spec.setHotShare(value == null ? null : requireDouble(key, value));
        case "surge-ratio", "surgeRatio" -> spec.setSurgeRatio(value == null ? null : requireDouble(key, value));
        case "cool-qps", "coolQps" -> spec.setCoolQps(value == null ? null : requireInt(key, value));
        case "cool-for", "coolFor" -> spec.setCoolFor(value == null ? null : requireDuration(key, value));
        case "cool-after", "coolAfter" -> spec.setCoolAfter(value == null ? null : requireDuration(key, value));
        case "mode" -> spec.setMode(value == null ? RuleMode.SHADOW : requireRuleMode(value));
        default -> throw new IllegalArgumentException("unknown rule field '" + key + "'");
      }
    }
    return spec;
  }

  private static String requireString(String field, @Nullable Object value) {
    if (!(value instanceof String text) || text.isBlank()) {
      throw new IllegalArgumentException("rule '" + field + "' must be a non-blank string");
    }
    return text.trim();
  }

  private static int requireInt(String field, Object value) {
    if (value instanceof Integer i) {
      return i;
    }
    if (value instanceof Long l && l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE) {
      return l.intValue();
    }
    if (value instanceof Short s) {
      return s.intValue();
    }
    if (value instanceof Byte b) {
      return b.intValue();
    }
    throw new IllegalArgumentException("rule '" + field + "' must be an integer");
  }

  private static double requireDouble(String field, Object value) {
    if (value instanceof Number number && !(value instanceof Boolean)) {
      double parsed = number.doubleValue();
      if (Double.isFinite(parsed)) {
        return parsed;
      }
    }
    throw new IllegalArgumentException("rule '" + field + "' must be a finite number");
  }

  private static Duration requireDuration(String field, Object value) {
    if (value instanceof Duration duration) {
      return duration;
    }
    if (value instanceof String text && !text.isBlank()) {
      try {
        return DurationStyle.detectAndParse(text.trim());
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("rule '" + field + "' has invalid duration '" + text + "'", e);
      }
    }
    throw new IllegalArgumentException("rule '" + field + "' must be a duration string");
  }

  private static RuleMode requireRuleMode(Object value) {
    if (value instanceof RuleMode mode) {
      return mode;
    }
    if (value instanceof String text && !text.isBlank()) {
      try {
        return RuleMode.valueOf(text.trim().toUpperCase(Locale.ROOT));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("rule 'mode' must be ACTIVE or SHADOW, got '" + text + "'", e);
      }
    }
    throw new IllegalArgumentException("rule 'mode' must be ACTIVE or SHADOW");
  }

  /**
   * Resolves the sliding-window admission cap: {@code -1} disables it ({@code 0L} internally),
   * positive values apply verbatim, and {@code 0} auto-sizes from 30% of max heap clamped to
   * {@code [10_000, 1_000_000]}.
   */
  static long resolveMaxTrackedKeys(int configured, WindowGeometry window) {
    if (configured < 0) {
      return 0L;
    }
    if (configured > 0) {
      return configured;
    }
    long maxHeap = Runtime.getRuntime().maxMemory();
    long bytesPerKey = estimatedBytesPerKey(window);
    long auto = (long) ((maxHeap * 0.30d) / bytesPerKey);
    return Math.max(AUTO_MIN_TRACKED_KEYS, Math.min(AUTO_MAX_TRACKED_KEYS, auto));
  }

  private static long estimatedBytesPerKey(WindowGeometry window) {
    return 2L * window.alignedSlices() * Long.BYTES + 96L;
  }

  /** Computes the power-of-two wheel count clamped to {@code [2, 8]} from available processors. */
  static int autoCoolingThreads() {
    int target = Math.max(2, Math.min(8, Runtime.getRuntime().availableProcessors() / 2));
    return CoolingWheels.alignPowerOfTwo(target);
  }

  /** Parses the unified {@code match} grammar into matcher type and normalized pattern. */
  record ParsedMatch(MatchType type, String pattern) {}

  private static final class Validator {

    private final List<String> errors = new ArrayList<>();
    private final @Nullable WorkerProperties properties;
    private final boolean emitWarnings;
    private @Nullable WindowGeometry window;
    private long checkIntervalMs;

    private Validator(WorkerProperties properties, boolean emitWarnings) {
      this.properties = properties;
      this.emitWarnings = emitWarnings;
    }

    private Validator(WindowGeometry window, boolean emitWarnings) {
      this.properties = null;
      this.window = window;
      this.emitWarnings = emitWarnings;
      this.checkIntervalMs = window.windowMs();
    }

    private DetectionSettings validate() {
      WorkerProperties props = Objects.requireNonNull(properties);
      if (props.getMaxTrackedKeys() < -1) {
        errors.add("max-tracked-keys must be >= -1");
      }
      if (props.getMaxHotKeys() < 1) {
        errors.add("max-hot-keys must be >= 1");
      }
      WorkerProperties.BroadcastRate rate = props.getBroadcastRate();
      if (rate.getHot() < 1) {
        errors.add("broadcast-rate.hot must be >= 1");
      }
      if (rate.getCool() < 1) {
        errors.add("broadcast-rate.cool must be >= 1");
      }

      window = resolveGeometry(props.getWindow());
      List<WorkerProperties.RuleSpec> configuredRules = props.getRules();
      if (configuredRules == null) {
        errors.add("rules must not be null; use an empty list");
        configuredRules = List.of();
      }

      long retentionMs = MIN_RETENTION_MS;
      long warmupDurationMs = 0L;
      RuleSet ruleSet = null;
      if (window != null) {
        retentionMs = Math.max(MIN_RETENTION_MS, window.windowMs());
        checkIntervalMs = window.windowMs();
        warmupDurationMs = resolveWarmupDuration(props.getWarmupDuration(), window);
        ruleSet = resolveRuleSet(props.getDefaults(), configuredRules);
      }

      if (!errors.isEmpty()) {
        throw invalidConfiguration();
      }

      WindowGeometry resolvedWindow = Objects.requireNonNull(window);
      RuleSet resolvedRules = Objects.requireNonNull(ruleSet);
      long maxTrackedKeys = resolveMaxTrackedKeys(props.getMaxTrackedKeys(), resolvedWindow);
      int coolingThreads = autoCoolingThreads();

      DetectionSettings settings = new DetectionSettings(
        props.isDetectionEnabled(),
        resolvedWindow,
        resolvedRules,
        maxTrackedKeys,
        retentionMs,
        SWEEP_INTERVAL_MS,
        coolingThreads,
        props.getMaxHotKeys(),
        rate.getHot(),
        rate.getCool(),
        warmupDurationMs
      );
      if (emitWarnings) {
        settings.warn();
      }
      return settings;
    }

    private RuleSet validateRules(
      WorkerProperties.RuleDefaults defaults,
      List<WorkerProperties.RuleSpec> configuredRules
    ) {
      List<WorkerProperties.RuleSpec> rules = configuredRules;
      if (rules == null) {
        errors.add("rules must not be null; use an empty list");
        rules = List.of();
      }
      RuleSet resolved = resolveRuleSet(defaults, rules);
      if (!errors.isEmpty() || resolved == null) {
        throw invalidConfiguration();
      }
      return resolved;
    }

    private HotKeyRule validateSingleRule(WorkerProperties.RuleSpec spec, int order) {
      if (spec == null) {
        errors.add("rule must not be null");
        throw invalidConfiguration();
      }
      String rawId = spec.getId();
      if (rawId == null || rawId.isBlank()) {
        errors.add("rule id is required");
        throw invalidConfiguration();
      }
      String id = rawId.trim();
      if (DEFAULT_RULE_ID.equals(id)) {
        errors.add("rule id '" + DEFAULT_RULE_ID + "' is reserved");
        throw invalidConfiguration();
      }
      HotKeyRule resolved = resolveExplicitRule(id, spec, order);
      if (!errors.isEmpty() || resolved == null) {
        throw invalidConfiguration();
      }
      return resolved;
    }

    private IllegalStateException invalidConfiguration() {
      return new IllegalStateException("Invalid zeta.worker configuration:\n  - " + String.join("\n  - ", errors));
    }

    private WindowGeometry window() {
      return Objects.requireNonNull(window);
    }

    private @Nullable WindowGeometry resolveGeometry(@Nullable Duration duration) {
      long durationMs = millis(duration, "window");
      if (durationMs <= 0L) {
        return null;
      }
      if (durationMs < WorkerProperties.MIN_INTERVAL_MS) {
        errors.add("window (" + durationMs + "ms) must be >= " + WorkerProperties.MIN_INTERVAL_MS + "ms");
        return null;
      }
      try {
        WindowGeometry geometry = WindowGeometry.of(durationMs, INTERNAL_SLICES);
        if (!geometry.exact()) {
          log.warn(
            "zeta.worker.window ({}ms) is not evenly divisible by {} slices; effective window is {}ms ({}ms/slice)",
            durationMs,
            geometry.alignedSlices(),
            geometry.windowMs(),
            geometry.sliceMs()
          );
        }
        return geometry;
      } catch (IllegalArgumentException e) {
        errors.add("window: " + e.getMessage());
        return null;
      }
    }

    private @Nullable RuleSet resolveRuleSet(
      WorkerProperties.@Nullable RuleDefaults defaults,
      List<WorkerProperties.RuleSpec> configuredRules
    ) {
      HotKeyRule defaultRule = resolveDefaultRule(defaults);
      List<HotKeyRule> rules = resolveConfiguredRules(configuredRules);
      if (!errors.isEmpty() || defaultRule == null) {
        return null;
      }
      return RuleSet.of(rules, defaultRule);
    }

    private @Nullable HotKeyRule resolveDefaultRule(WorkerProperties.@Nullable RuleDefaults defaults) {
      if (defaults == null) {
        errors.add("defaults must not be null");
        return null;
      }
      int hotQps = defaults.getHotQps() != null ? defaults.getHotQps() : WorkerProperties.DEFAULT_HOT_QPS;
      return resolveRule(
        DEFAULT_RULE_ID,
        MatchType.REGEX,
        ".*",
        Integer.MIN_VALUE,
        -1,
        hotQps,
        defaults.getHotShare(),
        defaults.getSurgeRatio(),
        defaults.getCoolQps(),
        defaults.getCoolFor(),
        defaults.getCoolAfter(),
        RuleMode.ACTIVE
      );
    }

    private List<HotKeyRule> resolveConfiguredRules(List<WorkerProperties.RuleSpec> configured) {
      List<HotKeyRule> rules = new ArrayList<>();
      Set<String> ids = new HashSet<>();
      ids.add(DEFAULT_RULE_ID);
      for (int i = 0; i < configured.size(); i++) {
        WorkerProperties.RuleSpec spec = configured.get(i);
        if (spec == null) {
          errors.add("rules[" + i + "] must not be null");
          continue;
        }
        String rawId = spec.getId();
        String id = rawId == null || rawId.isBlank() ? "rule-" + (i + 1) : rawId.trim();
        if (!ids.add(id)) {
          errors.add("rules[" + i + "].id '" + id + "' is duplicated");
          continue;
        }
        HotKeyRule resolved = resolveExplicitRule(id, spec, i);
        if (resolved != null) {
          rules.add(resolved);
        }
      }
      return rules;
    }

    private @Nullable HotKeyRule resolveExplicitRule(String id, WorkerProperties.RuleSpec spec, int order) {
      ParsedMatch parsed = parseMatch(id, spec.getMatch());
      if (parsed == null) {
        return null;
      }
      Integer hotQps = spec.getHotQps();
      if (hotQps == null) {
        errors.add("rule '" + id + "'.hot-qps is required");
        return null;
      }
      RuleMode mode = spec.getMode();
      if (mode == null) {
        errors.add("rule '" + id + "'.mode must not be null");
        return null;
      }
      return resolveRule(
        id,
        parsed.type(),
        parsed.pattern(),
        spec.getPriority(),
        order,
        hotQps,
        spec.getHotShare(),
        spec.getSurgeRatio(),
        spec.getCoolQps(),
        spec.getCoolFor(),
        spec.getCoolAfter(),
        mode
      );
    }

    /**
     * Unified {@code match} grammar: {@code regex:<pattern>} selects regex, {@code <prefix>*} with
     * a single trailing {@code *} selects prefix, and anything else selects exact match.
     */
    private @Nullable ParsedMatch parseMatch(String id, @Nullable String rawMatch) {
      if (rawMatch == null || rawMatch.isBlank()) {
        errors.add("rule '" + id + "' has a blank match");
        return null;
      }
      if (rawMatch.startsWith(REGEX_PREFIX)) {
        String pattern = rawMatch.substring(REGEX_PREFIX.length());
        if (pattern.isBlank()) {
          errors.add("rule '" + id + "' has a blank regex match");
          return null;
        }
        return new ParsedMatch(MatchType.REGEX, pattern);
      }
      if (rawMatch.endsWith("*") && rawMatch.indexOf('*') == rawMatch.length() - 1) {
        String prefix = rawMatch.substring(0, rawMatch.length() - 1);
        if (prefix.isBlank()) {
          errors.add("rule '" + id + "' has a blank prefix match '*'");
          return null;
        }
        return new ParsedMatch(MatchType.PREFIX, prefix);
      }
      return new ParsedMatch(MatchType.EXACT, rawMatch);
    }

    private @Nullable HotKeyRule resolveRule(
      String id,
      MatchType type,
      String pattern,
      int priority,
      int order,
      int hotQps,
      @Nullable Double rawHotShare,
      @Nullable Double rawSurgeRatio,
      @Nullable Integer coolQps,
      @Nullable Duration coolFor,
      @Nullable Duration coolAfter,
      RuleMode mode
    ) {
      if (hotQps < 1) {
        errors.add("rule '" + id + "'.hot-qps must be >= 1");
        return null;
      }
      double hotShare = resolveHotShare(id, type, rawHotShare);
      if (hotShare < 0.0d) {
        return null;
      }
      double surgeRatio = resolveSurgeRatio(id, rawSurgeRatio);
      if (surgeRatio < 0.0d) {
        return null;
      }
      long hotCount = window().toWindowCount(hotQps);
      CoolParameters cool = resolveCool(id, hotQps, hotCount, coolQps, coolFor, coolAfter);
      if (cool == null) {
        return null;
      }
      long effectiveHotQps = window().toEffectiveQps(hotCount);
      if (emitWarnings && effectiveHotQps < 10) {
        logLowHotThreshold(id, hotCount, window(), effectiveHotQps);
      }
      Pattern regex = null;
      if (type == MatchType.REGEX) {
        try {
          regex = Pattern.compile(pattern);
        } catch (PatternSyntaxException e) {
          errors.add("rule '" + id + "' has an invalid regex: " + e.getDescription());
          return null;
        }
      }
      return new HotKeyRule(
        id,
        type,
        pattern,
        priority,
        order,
        hotCount,
        cool.coolCount(),
        cool.lowQpsForMs(),
        cool.checkIntervalMs(),
        regex,
        hotShare,
        surgeRatio,
        mode
      );
    }

    private double resolveHotShare(String id, MatchType type, @Nullable Double rawShare) {
      if (rawShare == null) {
        return 0.0d;
      }
      double share = rawShare;
      if (!Double.isFinite(share) || share <= 0.0d || share > 1.0d) {
        errors.add("rule '" + id + "'.hot-share must be finite and in (0.0, 1.0]");
        return -1.0d;
      }
      if (type == MatchType.EXACT) {
        errors.add("rule '" + id + "'.hot-share is not supported on exact rules");
        return -1.0d;
      }
      return share;
    }

    private double resolveSurgeRatio(String id, @Nullable Double rawSurgeRatio) {
      if (rawSurgeRatio == null) {
        return 0.0d;
      }
      double ratio = rawSurgeRatio;
      if (!Double.isFinite(ratio) || ratio <= 1.0d) {
        errors.add("rule '" + id + "'.surge-ratio must be finite and > 1.0");
        return -1.0d;
      }
      return ratio;
    }

    private @Nullable CoolParameters resolveCool(
      String id,
      int hotQps,
      long hotCount,
      @Nullable Integer coolQps,
      @Nullable Duration coolFor,
      @Nullable Duration coolAfter
    ) {
      if (coolAfter != null && (coolQps != null || coolFor != null)) {
        errors.add("rule '" + id + "' cannot combine cool-after with cool-qps or cool-for");
        return null;
      }
      if (coolAfter != null) {
        long coolAfterMs = millis(coolAfter, "rule '" + id + "'.cool-after");
        if (coolAfterMs <= 0L) {
          return null;
        }
        if (coolAfterMs < MIN_COOL_AFTER_MS) {
          errors.add("rule '" + id + "'.cool-after must be >= 1s");
          return null;
        }
        return new CoolParameters(0L, 0L, coolAfterMs);
      }
      int resolvedCoolQps = coolQps != null ? coolQps : Math.max(1, hotQps / 10);
      if (resolvedCoolQps < 1) {
        errors.add("rule '" + id + "'.cool-qps must be >= 1");
        return null;
      }
      Duration resolvedCoolFor = coolFor != null ? coolFor : WorkerProperties.DEFAULT_COOL_FOR;
      long lowQpsForMs = millis(resolvedCoolFor, "rule '" + id + "'.cool-for");
      if (lowQpsForMs <= 0L) {
        return null;
      }
      if (lowQpsForMs < window().windowMs()) {
        errors.add(
          "rule '" +
            id +
            "'.cool-for (" +
            lowQpsForMs +
            "ms) must be >= effective window (" +
            window().windowMs() +
            "ms)"
        );
        return null;
      }
      long coolCount = window().toWindowCount(resolvedCoolQps);
      if (coolCount >= hotCount) {
        errors.add("rule '" + id + "': coolCount (" + coolCount + ") must be < hotCount (" + hotCount + ")");
        return null;
      }
      return new CoolParameters(coolCount, lowQpsForMs, checkIntervalMs);
    }

    private long resolveWarmupDuration(@Nullable Duration raw, WindowGeometry resolvedWindow) {
      if (raw == null) {
        long windowMs = resolvedWindow.windowMs();
        return windowMs <= Long.MAX_VALUE / 2L ? windowMs * 2L : Long.MAX_VALUE;
      }
      try {
        long ms = raw.toMillis();
        if (ms < 0L) {
          errors.add("warmup-duration must be >= 0");
          return 0L;
        }
        return ms;
      } catch (ArithmeticException e) {
        errors.add("warmup-duration exceeds the maximum supported millisecond value");
        return 0L;
      }
    }

    private long millis(@Nullable Duration value, String name) {
      if (value == null) {
        errors.add(name + " is required");
        return 0L;
      }
      try {
        long ms = value.toMillis();
        if (ms <= 0L) {
          errors.add(name + " must be positive");
        }
        return ms;
      } catch (ArithmeticException e) {
        errors.add(name + " exceeds the maximum supported millisecond value");
        return 0L;
      }
    }

    private record CoolParameters(long coolCount, long lowQpsForMs, long checkIntervalMs) {}
  }

  void warn() {
    if (!enabled) {
      return;
    }
    if (warmupDurationMs > 0L && warmupDurationMs < window.windowMs()) {
      log.warn(
        "zeta.worker.warmup-duration ({}ms) is shorter than effective window ({}ms); windows may be incomplete on activation",
        warmupDurationMs,
        window.windowMs()
      );
    }
    if (maxTrackedKeys > 0L && maxHotKeys > maxTrackedKeys) {
      log.warn(
        "zeta.worker.max-hot-keys ({}) exceeds max-tracked-keys ({}); the seat cap can never bind",
        maxHotKeys,
        maxTrackedKeys
      );
    }
    if (maxTrackedKeys > 0L) {
      long maxHeap = Runtime.getRuntime().maxMemory();
      long bytesPerKey = estimatedBytesPerKey(window);
      long estimatedBytes =
        maxTrackedKeys > Long.MAX_VALUE / bytesPerKey ? Long.MAX_VALUE : maxTrackedKeys * bytesPerKey;
      if (estimatedBytes > maxHeap / 2L) {
        log.warn(
          "max-tracked-keys ({}) projects ~{} MiB for the window table alone, over half of {} MiB max heap",
          maxTrackedKeys,
          estimatedBytes / (1024L * 1024L),
          maxHeap / (1024L * 1024L)
        );
      }
    }
    long checksPerSecond = 0L;
    long refreshPerLanePerSecond = 0L;
    for (HotKeyRule rule : ruleSet.allRules()) {
      long ruleRate = (maxHotKeys * 1_000L) / rule.checkIntervalMs();
      if (rule.isExpire()) {
        refreshPerLanePerSecond = Math.max(refreshPerLanePerSecond, ruleRate);
      } else {
        checksPerSecond = Math.max(checksPerSecond, ruleRate);
        if ((double) rule.coolCount() > (double) rule.hotCount() * 0.9d) {
          log.warn(
            "rule '{}': cool-qps (~{} qps) is within 10% of hot-qps (~{} qps); the hysteresis band is very narrow",
            rule.id(),
            window.toEffectiveQps(rule.coolCount()),
            window.toEffectiveQps(rule.hotCount())
          );
        }
      }
    }
    long checksPerWheel = 200_000L;
    if (checksPerSecond > checksPerWheel * coolingThreads) {
      log.warn(
        "max-hot-keys / window projects ~{}/s of cooling checks, above {} checks/s across {} wheels",
        checksPerSecond,
        checksPerWheel * coolingThreads,
        coolingThreads
      );
    }
    long narrowestLaneBudget = Math.min(maxHotBroadcastsPerSecond, maxCoolBroadcastsPerSecond);
    if (refreshPerLanePerSecond > narrowestLaneBudget) {
      log.warn(
        "Fixed-expire rules can emit ~{}/s per decision lane, above the narrowest budget ({} HOT/s, {} COOL/s)",
        refreshPerLanePerSecond,
        maxHotBroadcastsPerSecond,
        maxCoolBroadcastsPerSecond
      );
    }
  }

  void warnLowThresholds() {
    for (HotKeyRule rule : ruleSet.allRules()) {
      long effectiveHotQps = window.toEffectiveQps(rule.hotCount());
      if (effectiveHotQps < 10) {
        logLowHotThreshold(rule.id(), rule.hotCount(), window, effectiveHotQps);
      }
    }
  }

  private static void logLowHotThreshold(String id, long hotCount, WindowGeometry window, long effectiveHotQps) {
    log.warn(
      "rule '{}' promotes at {} accesses per {}ms window (~{} qps): single bursts may flap near threshold",
      id,
      hotCount,
      window.windowMs(),
      effectiveHotQps
    );
  }
}
