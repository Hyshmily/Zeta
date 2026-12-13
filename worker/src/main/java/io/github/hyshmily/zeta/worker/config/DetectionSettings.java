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

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.rule.CoolStrategy;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * The detection configuration, validated once and resolved into the objects the runtime uses.
 *
 * <p>Everything that can be checked without traffic is checked here, in one pass, so a
 * misconfiguration fails startup with every problem listed instead of surfacing as a key that
 * never cools. Thresholds are converted from QPS to window counts against the <b>effective</b>
 * window ({@link WindowGeometry#windowMs()}), never the configured duration: {@code 1000ms / 16}
 * is a 992ms window, and converting against 1000 would make every rule 0.8% stricter than its
 * author intended.
 *
 * @param enabled             whether the pipeline evaluates reports at all
 * @param window              the aligned geometry every rule is converted against
 * @param ruleSet             the resolved, ordered rule snapshot
 * @param retentionMs         idle-window reclamation threshold
 * @param sweepIntervalMs     timer-repair cadence
 * @param coolingThreads      number of striped cool-down wheels (one advancing thread each)
 * @param maxActiveHotKeys    HOT seats
 * @param maxHotBroadcastsPerSecond  HOT send budget
 * @param maxCoolBroadcastsPerSecond COOL send budget
 */
@Slf4j
public record DetectionSettings(
  boolean enabled,
  WindowGeometry window,
  RuleSet ruleSet,
  long retentionMs,
  long sweepIntervalMs,
  int coolingThreads,
  int maxActiveHotKeys,
  int maxHotBroadcastsPerSecond,
  int maxCoolBroadcastsPerSecond
) {
  /** The reserved id of the default rule; a configured rule may not reuse it. */
  private static final String DEFAULT_RULE_ID = "defaults";

  /**
   * Placeholder default used when detection is disabled and no default rule resolved. A disabled
   * pipeline never resolves a rule, but the resolver and the endpoint still need a well-formed
   * snapshot: the match-all pattern makes a direct {@code matches} call true, and the threshold is
   * a real one rather than {@link Long#MAX_VALUE}, which the endpoint would render as an absurd
   * effective QPS.
   */
  private static final HotKeyRule DISABLED_DEFAULT_RULE = new HotKeyRule(
    DEFAULT_RULE_ID,
    MatchType.REGEX,
    ".*",
    Integer.MIN_VALUE,
    -1,
    1L,
    0L,
    0L,
    60_000L,
    null
  );

  /**
   * Validates the whole detection block and resolves it.
   *
   * @param properties the worker configuration
   * @return the resolved settings
   * @throws IllegalStateException listing every violation found
   */
  public static DetectionSettings of(WorkerProperties properties) {
    return new Validator(properties).validate();
  }

  /**
   * One startup pass over the detection block. The validator owns the error sink and the two
   * derived values every rule conversion needs, so neither has to travel through the whole call
   * chain.
   */
  private static final class Validator {

    private final List<String> errors = new ArrayList<>();
    private final WorkerProperties.Detection detection;
    private final WorkerProperties properties;
    private @Nullable WindowGeometry window;
    private long checkIntervalMs;

    private Validator(WorkerProperties properties) {
      this.properties = properties;
      this.detection = properties.getDetection();
    }

    private DetectionSettings validate() {
      if (detection == null) {
        throw new IllegalStateException("Invalid zeta.worker.detection configuration:\n  - detection must not be null");
      }
      WorkerProperties.Window windowConfig = detection.getWindow();
      if (windowConfig == null) {
        errors.add("detection.window must not be null");
      } else {
        window = resolveGeometry(windowConfig);
      }
      WorkerProperties.Cooling cooling = detection.getCooling();
      if (cooling == null) {
        errors.add("detection.cooling must not be null");
        cooling = new WorkerProperties.Cooling();
      }
      WorkerProperties.Limits limits = detection.getLimits();
      if (limits == null) {
        errors.add("detection.limits must not be null");
        limits = new WorkerProperties.Limits();
      }
      List<WorkerProperties.Rule> configuredRules = detection.getRules();
      if (configuredRules == null) {
        errors.add("detection.rules must not be null; use an empty list");
        configuredRules = List.of();
      }
      // cooling.threads (1..128) and every limit (>= 1) are the bean-validation constraints on
      // WorkerProperties, so binding rejects them before this class reads the value.
      int coolingThreads = CoolingWheels.alignPowerOfTwo(cooling.getThreads());
      if (coolingThreads != cooling.getThreads()) {
        log.warn(
          "detection.cooling.threads ({}) is aligned up to {} wheels: a power-of-two wheel count keeps every cooling " +
            "thread on its own hash stripes instead of sharing registry locks with another wheel",
          cooling.getThreads(),
          coolingThreads
        );
      }
      boolean lowQps = usesLowQps(configuredRules);
      // The re-check period only governs LOW_QPS rules. An EXPIRE-only configuration must not be
      // forced to shrink it to fit a short window the rule never reads.
      checkIntervalMs = lowQps
        ? millis(cooling.getLowQpsCheckInterval(), "detection.cooling.low-qps-check-interval")
        : 0L;
      long sweepIntervalMs = millis(cooling.getSweepInterval(), "detection.cooling.sweep-interval");
      if (sweepIntervalMs > 0 && sweepIntervalMs < 1_000L) {
        errors.add("detection.cooling.sweep-interval (" + sweepIntervalMs + "ms) must be >= 1000ms");
      }

      long retentionMs = windowConfig == null ? 0L : millis(windowConfig.getRetention(), "detection.window.retention");
      RuleSet ruleSet = null;
      if (window != null) {
        validateWindowBounds(retentionMs, lowQps);
        ruleSet = resolveRuleSet(configuredRules);
      }

      if (!errors.isEmpty()) {
        throw new IllegalStateException(
          "Invalid zeta.worker.detection configuration:\n  - " + String.join("\n  - ", errors)
        );
      }

      DetectionSettings settings = new DetectionSettings(
        detection.isEnabled(),
        Objects.requireNonNull(window, "window is present when the error list is empty"),
        Objects.requireNonNull(ruleSet, "rule set is resolved when the window is present"),
        retentionMs,
        sweepIntervalMs,
        coolingThreads,
        limits.getMaxActiveHotKeys(),
        limits.getMaxHotBroadcastsPerSecond(),
        limits.getMaxCoolBroadcastsPerSecond()
      );
      settings.warn(properties.getMaxTrackedKeys());
      return settings;
    }

    /**
     * Returns the resolved geometry. Every caller runs after {@code validate()} recorded a missing
     * window as an error, so reaching one of them with a null geometry is a bug in this class.
     */
    private WindowGeometry window() {
      return Objects.requireNonNull(window, "the window geometry is resolved before any bound is checked");
    }

    private void validateWindowBounds(long retentionMs, boolean lowQps) {
      if (retentionMs > 0 && retentionMs < window().windowMs()) {
        errors.add(
          "detection.window.retention (" +
            retentionMs +
            "ms) must be >= detection.window.duration (" +
            window().windowMs() +
            "ms)"
        );
      }
      if (!lowQps) {
        return;
      }
      // The upper bound is the CONFIGURED duration, not the effective window: `1s` against a
      // 992ms window is a rounding artifact of the slice alignment, not a slower re-check.
      if (checkIntervalMs > window().configuredMs()) {
        errors.add(
          "detection.cooling.low-qps-check-interval (" +
            checkIntervalMs +
            "ms) must be <= window.duration (" +
            window().configuredMs() +
            "ms)"
        );
      }
      if (checkIntervalMs > 0 && checkIntervalMs < window().sliceMs()) {
        errors.add(
          "detection.cooling.low-qps-check-interval (" +
            checkIntervalMs +
            "ms) must be >= one slice (" +
            window().sliceMs() +
            "ms)"
        );
      }
    }

    /**
     * Whether any rule would actually read the global LOW_QPS re-check interval.
     */
    private boolean usesLowQps(List<WorkerProperties.Rule> configuredRules) {
      WorkerProperties.Defaults defaults = detection.getDefaults();
      if (defaults != null && isLowQps(defaults.getCool())) {
        return true;
      }
      for (WorkerProperties.Rule rule : configuredRules) {
        if (rule != null && isLowQps(rule.getCool())) {
          return true;
        }
      }
      return false;
    }

    /** Whether this cool block would read the LOW_QPS re-check interval; a missing block reads none. */
    private static boolean isLowQps(WorkerProperties.@Nullable Cool cool) {
      return cool != null && cool.getStrategy() == CoolStrategy.COOL_FOR_LOW_QPS;
    }

    @Nullable
    private WindowGeometry resolveGeometry(WorkerProperties.Window windowConfig) {
      long durationMs = millis(windowConfig.getDuration(), "detection.window.duration");
      try {
        WindowGeometry geometry = WindowGeometry.of(durationMs, windowConfig.getSlices());
        if (!geometry.exact()) {
          log.warn(
            "detection.window.duration ({}ms) is not evenly divisible by the aligned slice count ({}); " +
              "the effective window is {}ms with {}ms slices, and every threshold is converted against {}ms",
            durationMs,
            geometry.alignedSlices(),
            geometry.windowMs(),
            geometry.sliceMs(),
            geometry.windowMs()
          );
        }
        return geometry;
      } catch (IllegalArgumentException e) {
        errors.add("detection.window: " + e.getMessage());
        return null;
      }
    }

    @Nullable
    private RuleSet resolveRuleSet(List<WorkerProperties.Rule> configuredRules) {
      HotKeyRule defaultRule = resolveDefaultRule();
      List<HotKeyRule> rules = resolveConfiguredRules(configuredRules);
      if (defaultRule == null) {
        return detection.isEnabled() ? null : RuleSet.of(rules, DISABLED_DEFAULT_RULE);
      }
      return RuleSet.of(rules, defaultRule);
    }

    @Nullable
    private HotKeyRule resolveDefaultRule() {
      WorkerProperties.Defaults defaults = detection.getDefaults();
      Integer hotQps = defaults != null ? defaults.getHotQps() : null;
      WorkerProperties.Cool cool = defaults != null ? defaults.getCool() : null;
      if (hotQps == null || cool == null) {
        if (detection.isEnabled()) {
          errors.add("detection.defaults is required in full (hot-qps + cool) when detection is enabled");
        }
        return null;
      }
      return resolveRule(DEFAULT_RULE_ID, MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, hotQps, cool);
    }

    private List<HotKeyRule> resolveConfiguredRules(List<WorkerProperties.Rule> configured) {
      List<HotKeyRule> rules = new ArrayList<>();
      Set<String> ids = new HashSet<>();
      // The default rule's binding is keyed by this id; a configured rule that reuses it would
      // overwrite the default's counters and make unmatched keys resolve against the wrong rule.
      ids.add(DEFAULT_RULE_ID);
      for (int i = 0; i < configured.size(); i++) {
        WorkerProperties.Rule rule = configured.get(i);
        if (rule == null) {
          errors.add("detection.rules[" + i + "] must not be null");
          continue;
        }
        // Trim before the reserved-id comparison: " defaults " is the default rule's id with
        // padding, not a different rule, and an untrimmed metric tag would split the series.
        String rawId = rule.getId();
        String id = rawId == null || rawId.isBlank() ? "rule-" + (i + 1) : rawId.trim();
        if (!ids.add(id)) {
          // The first definition owns the id; keeping the duplicate would make RuleSet.of throw a
          // bare IllegalArgumentException before the validator can report its collected errors.
          errors.add("detection.rules[" + i + "].id '" + id + "' is duplicated");
          continue;
        }
        WorkerProperties.Match match = rule.getMatch();
        if (match == null) {
          errors.add("detection.rules[" + i + "].match.type is required");
          continue;
        }
        MatchType type = match.getType();
        if (type == null) {
          errors.add("detection.rules[" + i + "].match.type is required");
          continue;
        }
        Integer hotQps = rule.getHotQps();
        WorkerProperties.Cool cool = rule.getCool();
        if (hotQps == null || cool == null) {
          errors.add("detection.rules[" + i + "] (" + id + ") is incomplete: hot-qps + cool are required");
          continue;
        }
        String pattern = normalizeMatchKey(id, type, match.getKey());
        if (pattern == null) {
          continue;
        }
        HotKeyRule resolved = resolveRule(id, type, pattern, rule.getPriority(), i, hotQps, cool);
        if (resolved != null) {
          rules.add(resolved);
        }
      }
      return rules;
    }

    /**
     * Validates and normalizes {@code match.key}, applying the trailing-wildcard sugar:
     * {@code PREFIX} with {@code users:*} configures the prefix {@code users:}, because that is the
     * form an operator writes and the only form a text prefix can honour.
     *
     * <p>A {@code PREFIX} pattern may carry no other {@code '*'}: prefix matching is a literal
     * {@code startsWith}, so {@code users:*:profile} would silently match no key at all. It is
     * refused here, at startup, instead of becoming a rule that never fires. {@code EXACT} and
     * {@code REGEX} patterns are untouched — a business key may contain {@code '*'}, and a regex
     * owns its own syntax.
     *
     * @param id   the rule id, for error messages
     * @param type the rule's match type (never {@code null})
     * @param key  the configured {@code match.key}, possibly {@code null}
     * @return the normalized non-blank pattern, or {@code null} when an error was appended
     */
    @Nullable
    private String normalizeMatchKey(String id, MatchType type, @Nullable String key) {
      if (key == null || key.isBlank()) {
        errors.add("rule '" + id + "' has a blank match.key");
        return null;
      }
      if (type != MatchType.PREFIX || key.indexOf('*') < 0) {
        return key;
      }
      // One trailing '*' and nothing else: the bare '*' leaves no prefix to match on, and an inner
      // '*' has no meaning in a startsWith test.
      if (key.length() == 1 || key.indexOf('*') != key.length() - 1) {
        errors.add(
          "rule '" +
            id +
            "' has an ambiguous match.key '" +
            CacheKeysPolicy.formatForLog(key) +
            "': a PREFIX rule accepts one trailing '*' and no other, so write 'users:*' or 'users:'"
        );
        return null;
      }
      String prefix = key.substring(0, key.length() - 1);
      if (prefix.isBlank()) {
        errors.add("rule '" + id + "' has a blank match.key");
        return null;
      }
      return prefix;
    }

    /**
     * Resolves one rule, appending every problem it has.
     *
     * <p>The callers have already validated {@code pattern}, {@code hotQps} and {@code cool}; the
     * default rule's pattern is match-all so a direct {@code matches} call has the same meaning as
     * the rule set's fallback. The rule set returns it directly when no other rule matched, so the
     * report path never consults that matcher.
     */
    @Nullable
    private HotKeyRule resolveRule(
      String id,
      MatchType type,
      String pattern,
      int priority,
      int order,
      int hotQps,
      WorkerProperties.Cool cool
    ) {
      if (hotQps < 1) {
        errors.add("rule '" + id + "'.hot-qps must be >= 1");
        return null;
      }

      // hotQps >= 1 and windowMs >= 1 guarantee toWindowCount(hotQps) >= 1.
      long hotCount = window().toWindowCount(hotQps);

      CoolParameters params = resolveCoolParameters(id, cool, hotCount);
      if (params == null) {
        return null;
      }

      if (window().toEffectiveQps(hotCount) < 10) {
        log.warn(
          "rule '{}' promotes at {} accesses per {}ms window (~{} qps): at that rate a single burst is " +
            "indistinguishable from Poisson noise and the rule will flap near its threshold",
          id,
          hotCount,
          window().windowMs(),
          hotQps
        );
      }
      // Compile here, not in HotKeyRule's constructor: a bad expression is a configuration error that
      // belongs in this error list with the other violations, not an exception used as control flow.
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
        params.coolCount(),
        params.lowQpsForMs(),
        params.checkIntervalMs(),
        regex
      );
    }

    /**
     * Resolves one rule's cool-down block into the three primitive parameters the runtime rule
     * stores.
     *
     * <p>Each strategy is checked against the fields it uses: EXPIRE rejects
     * {@code cool-qps}/{@code low-qps-for}, LOW_QPS rejects {@code cool-after} and requires a
     * non-empty hysteresis band plus a positive global re-check interval. The encoding is the
     * runtime contract: {@code coolCount == 0} means EXPIRE and stores the lifetime in
     * {@code checkIntervalMs}; a positive {@code coolCount} means LOW_QPS and stores the dwell in
     * {@code lowQpsForMs}. Returning {@code null} means at least one error was appended.
     *
     * @param id       the rule id, for error messages
     * @param cool     the configured cool block (never {@code null})
     * @param hotCount the rule's already-converted promotion threshold
     * @return the validated parameters, or {@code null} when the block is invalid
     */
    @Nullable
    private CoolParameters resolveCoolParameters(String id, WorkerProperties.Cool cool, long hotCount) {
      CoolStrategy strategy = cool.getStrategy();
      if (strategy == null) {
        errors.add("rule '" + id + "'.cool.strategy is required");
        return null;
      }
      return switch (strategy) {
        case COOL_FOR_EXPIRE -> resolveExpire(id, cool);
        case COOL_FOR_LOW_QPS -> resolveLowQps(id, cool, hotCount);
      };
    }

    /** Validates the fixed-lifetime strategy: it owns {@code cool-after} and no low-QPS fields. */
    @Nullable
    private CoolParameters resolveExpire(String id, WorkerProperties.Cool cool) {
      if (cool.getCoolQps() != null || cool.getLowQpsFor() != null) {
        errors.add("rule '" + id + "' uses COOL_FOR_EXPIRE but sets cool-qps/low-qps-for; those fields have no effect");
        return null;
      }

      long coolAfterMs = millis(cool.getCoolAfter(), "rule '" + id + "'.cool.cool-after");
      if (coolAfterMs <= 0L) {
        // millis() already recorded the missing/zero/overflow error; the bound check below would
        // add a misleading "0ms must be >= 1s" line on top of it.
        return null;
      }
      if (coolAfterMs < 1_000L) {
        errors.add("rule '" + id + "'.cool.cool-after must be >= 1s");
        return null;
      }

      return new CoolParameters(0L, 0L, coolAfterMs);
    }

    /** Validates the low-QPS strategy: it owns {@code cool-qps}/{@code low-qps-for} and needs a non-empty band. */
    @Nullable
    private CoolParameters resolveLowQps(String id, WorkerProperties.Cool cool, long hotCount) {
      if (cool.getCoolAfter() != null) {
        errors.add("rule '" + id + "' uses COOL_FOR_LOW_QPS but sets cool-after; that field has no effect");
        return null;
      }

      Integer coolQps = cool.getCoolQps();
      if (coolQps == null || coolQps < 1) {
        errors.add("rule '" + id + "'.cool.cool-qps must be >= 1");
        return null;
      }

      long lowQpsForMs = millis(cool.getLowQpsFor(), "rule '" + id + "'.cool.low-qps-for");
      if (lowQpsForMs <= 0L) {
        // millis() already recorded the violation; do not follow it with a window-bound error.
        return null;
      }
      if (lowQpsForMs < window().windowMs()) {
        errors.add(
          "rule '" +
            id +
            "'.cool.low-qps-for (" +
            lowQpsForMs +
            "ms) must be >= the effective window (" +
            window().windowMs() +
            "ms)"
        );
        return null;
      }

      // coolQps >= 1 and windowMs >= 1 guarantee toWindowCount(coolQps) >= 1.
      long coolCount = window().toWindowCount(coolQps);

      if (coolCount >= hotCount) {
        errors.add(
          "rule '" +
            id +
            "': coolCount (" +
            coolCount +
            ") must be < hotCount (" +
            hotCount +
            "); with equal counts the hysteresis band is empty and one window flip cools the key"
        );
        return null;
      }

      if (checkIntervalMs < 1L) {
        // millis() already recorded the violation. Refusing to build here keeps the record's own
        // invariant from preempting the aggregated startup report with an IllegalArgumentException.
        return null;
      }

      return new CoolParameters(coolCount, lowQpsForMs, checkIntervalMs);
    }

    /**
     * Converts a configured duration to milliseconds, recording a missing, non-positive or
     * unrepresentably large value in {@link #errors}. The raw conversion is returned even when it is
     * invalid (0 for a missing or overflowing value), so a caller must treat any appended error as
     * fatal.
     *
     * @param value the configured duration, possibly {@code null}
     * @param name  the property path used in the error message
     * @return the duration in milliseconds, or 0 when the value is missing or overflows
     */
    private long millis(@Nullable Duration value, String name) {
      if (value == null) {
        errors.add(name + " is required");
        return 0L;
      }

      try {
        long ms = value.toMillis();
        if (ms <= 0) {
          errors.add(name + " must be positive");
        }
        return ms;
      } catch (ArithmeticException e) {
        // A Duration near Long.MAX_VALUE seconds cannot be represented in milliseconds. Catch it
        // here so the validator still reports every violation in one startup error instead of
        // letting the arithmetic exception escape the aggregation.
        errors.add(name + " exceeds the maximum supported millisecond value");
        return 0L;
      }
    }

    /**
     * The three primitive cool-down parameters a resolved rule carries. The strategy is encoded by
     * {@code coolCount == 0} (EXPIRE) versus {@code coolCount > 0} (LOW_QPS).
     */
    private record CoolParameters(long coolCount, long lowQpsForMs, long checkIntervalMs) {}
  }

  /**
   * Startup self-checks on the resolved settings. Called only after the validation gate, so the
   * conversions below can assume a positive check interval.
   *
   * @param maxTrackedKeys the configured window-table cap ({@code 0} disables the memory check)
   */
  private void warn(long maxTrackedKeys) {
    if (!enabled) {
      return;
    }

    if (maxTrackedKeys > 0 && maxActiveHotKeys > maxTrackedKeys) {
      log.warn(
        "detection.limits.max-active-hot-keys ({}) exceeds max-tracked-keys ({}); the seat cap can never bind",
        maxActiveHotKeys,
        maxTrackedKeys
      );
    }
    warnTrackedKeyMemory(maxTrackedKeys);
    if (window.alignedSlices() < 4) {
      log.warn(
        "detection.window.slices rounds to {} slice(s): the detector sums windowSize + 1 slices, so " +
          "the effective span is up to {}ms (the configured window is {}ms); use at least 4 slices",
        window.alignedSlices(),
        window.windowMs() + window.sliceMs(),
        window.windowMs()
      );
    }
    long checksPerSecond = 0L;
    long refreshPerLanePerSecond = 0L;
    for (HotKeyRule rule : ruleSet.allRules()) {
      long ruleRate = (maxActiveHotKeys * 1_000L) / rule.checkIntervalMs();
      if (rule.isExpire()) {
        // max-active-hot-keys is shared by every rule, so the worst-case refresh rate is the
        // fastest EXPIRE rule's per-key rate, not the sum across rules. Each refresh emits one HOT
        // and one COOL, which spend separate lane budgets.
        refreshPerLanePerSecond = Math.max(refreshPerLanePerSecond, ruleRate);
      } else {
        checksPerSecond = Math.max(checksPerSecond, ruleRate);
        // Compare the window counts in double: coolQps * 10 overflows long for a saturated
        // conversion, and going back through toEffectiveQps would add a second rounding step.
        if ((double) rule.coolCount() > (double) rule.hotCount() * 0.9d) {
          long coolQps = window.toEffectiveQps(rule.coolCount());
          long hotQps = window.toEffectiveQps(rule.hotCount());
          log.warn(
            "rule '{}': cool-qps (~{} qps) is within 10% of hot-qps (~{} qps); the hysteresis band is very narrow",
            rule.id(),
            coolQps,
            hotQps
          );
        }
      }
    }
    // A wheel thread inserts and fires in O(1) and allocates nothing; per-check cost is the registry
    // evaluation plus the wheel link. 200k checks/s on one wheel still spends only a few percent of
    // a core, so crossing the budget means the deployment is far beyond the design point.
    long checksPerWheel = 200_000L;
    if (checksPerSecond > checksPerWheel * coolingThreads) {
      log.warn(
        "max-active-hot-keys / low-qps-check-interval projects ~{}/s of checks, above {} checks/s ({} per wheel, " +
          "{} configured); add wheels (detection.cooling.threads) before the per-check evaluation dominates a " +
          "core, and expect the sweep to re-link checks that fall behind",
        checksPerSecond,
        checksPerWheel * coolingThreads,
        checksPerWheel,
        coolingThreads
      );
    }
    long narrowestLaneBudget = Math.min(maxHotBroadcastsPerSecond, maxCoolBroadcastsPerSecond);
    if (refreshPerLanePerSecond > narrowestLaneBudget) {
      log.warn(
        "COOL_FOR_EXPIRE rules can emit ~{}/s on each decision lane (one HOT and one COOL per refresh), " +
          "above the narrowest lane budget ({} HOT/s, {} COOL/s); still-hot keys will queue and be dropped",
        refreshPerLanePerSecond,
        maxHotBroadcastsPerSecond,
        maxCoolBroadcastsPerSecond
      );
    }
  }

  /**
   * Warns when the configured key cap projects a window table larger than half the heap.
   *
   * <p>The estimate is the worst case, one ring per tracked key: two {@code long} slots per slice,
   * plus the window object, a concurrent-map node and the key string. A key that only ever appears in
   * one slice carries a single count instead of the ring, so the real table is smaller — but the bound
   * has to hold for the flood that makes every key span slices. It is deliberately coarse; it catches
   * the common failure of keeping the 1M default on a sub-gigabyte container.
   *
   * @param maxTrackedKeys the configured cap ({@code 0} disables the check)
   */
  private void warnTrackedKeyMemory(long maxTrackedKeys) {
    if (maxTrackedKeys <= 0) {
      return;
    }
    long maxHeap = Runtime.getRuntime().maxMemory();
    long bytesPerKey = 2L * window.alignedSlices() * Long.BYTES + 96L;
    long estimatedBytes = maxTrackedKeys > Long.MAX_VALUE / bytesPerKey ? Long.MAX_VALUE : maxTrackedKeys * bytesPerKey;
    if (estimatedBytes <= maxHeap / 2) {
      return;
    }
    log.warn(
      "max-tracked-keys ({}) at a {}ms/{} slices window projects ~{} MiB for the window table alone, " +
        "over half of the {} MiB max heap; lower the cap or raise -Xmx before the table drives the JVM " +
        "into GC death",
      maxTrackedKeys,
      window.windowMs(),
      window.alignedSlices(),
      estimatedBytes / (1024L * 1024L),
      maxHeap / (1024L * 1024L)
    );
  }
}
