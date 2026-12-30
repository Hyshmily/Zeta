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
package io.github.hyshmily.zeta.worker.detection.rule;

import java.util.Comparator;
import java.util.regex.Pattern;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * One hot-key detection rule with its QPS thresholds pre-converted into window counts.
 *
 * <p><b>Flattened cool-down encoding.</b> {@code coolCount == 0} encodes {@code COOL_FOR_EXPIRE}
 * with its fixed HOT lifetime stored in {@code checkIntervalMs}; {@code coolCount > 0} encodes
 * {@code COOL_FOR_LOW_QPS} with its dwell duration in {@code lowQpsForMs} and re-check cadence in
 * {@code checkIntervalMs}. Because the configuration gate rejects fields unused by the active
 * strategy, the runtime reads primitive fields directly instead of dispatching through a policy
 * object.
 *
 * <p><b>Immutable binding.</b> A promoted key binds to the rule that promoted it for its entire
 * HOT lifetime; cooling reads the captured binding directly without re-resolving the key against
 * {@link RuleSet}.
 *
 * @param id              stable rule identifier used in metric tags and endpoints; unique per set
 * @param type            key matcher kind
 * @param pattern         exact business key, key prefix, or regex source
 * @param priority        higher value wins; primary sort key (allows regex to outrank exact rules)
 * @param order           declaration order used as the final tiebreaker
 * @param hotCount        window-count threshold that promotes ({@code ceil(hotQps * W / 1000)})
 * @param coolCount       window-count ceiling of the LOW_QPS band; {@code 0} encodes COOL_FOR_EXPIRE
 * @param lowQpsForMs     dwell duration below {@code coolCount} before cooling; {@code 0} for EXPIRE
 * @param checkIntervalMs LOW_QPS re-check period, or the fixed HOT lifetime for EXPIRE
 * @param regex           compiled {@code pattern} for {@link MatchType#REGEX} (compiled in the
 *                        constructor when {@code null}), or {@code null} for non-regex matchers
 * @param hotShare        minimum relative traffic share in {@code (0.0, 1.0]} required alongside
 *                        {@code hotCount}; {@code 0.0} disables share mode
 * @param surgeRatio      minimum ratio against the key's prior EWMA window baseline ({@code > 1.0})
 *                        required alongside {@code hotCount}; {@code 0.0} disables surge mode
 * @param mode            evaluation plane ({@link Mode#ACTIVE} or {@link Mode#SHADOW})
 */
public record HotKeyRule(
  String id,
  MatchType type,
  String pattern,
  int priority,
  int order,
  long hotCount,
  long coolCount,
  long lowQpsForMs,
  long checkIntervalMs,
  @Nullable Pattern regex,
  double hotShare,
  double surgeRatio,
  Mode mode
) implements Comparable<HotKeyRule> {
  /**
   * Evaluation plane of a {@link HotKeyRule}.
   *
   * <p>{@link #ACTIVE} rules participate in live HOT/COOL decisions, seat allocation, and wire
   * broadcasts. {@link #SHADOW} rules evaluate reported traffic solely in {@link ShadowTracker} and
   * shadow Micrometer meters without affecting live HOT sets or emitting wire frames.
   */
  public enum Mode {
    ACTIVE,
    SHADOW,
  }

  /** Creates a static-threshold active rule ({@code hotShare == 0.0, surgeRatio == 0.0}). */
  public HotKeyRule(
    String id,
    MatchType type,
    String pattern,
    int priority,
    int order,
    long hotCount,
    long coolCount,
    long lowQpsForMs,
    long checkIntervalMs,
    @Nullable Pattern regex
  ) {
    this(
      id,
      type,
      pattern,
      priority,
      order,
      hotCount,
      coolCount,
      lowQpsForMs,
      checkIntervalMs,
      regex,
      0.0d,
      0.0d,
      Mode.ACTIVE
    );
  }

  /** Creates an active rule without surge gating ({@code surgeRatio == 0.0}). */
  public HotKeyRule(
    String id,
    MatchType type,
    String pattern,
    int priority,
    int order,
    long hotCount,
    long coolCount,
    long lowQpsForMs,
    long checkIntervalMs,
    @Nullable Pattern regex,
    double hotShare
  ) {
    this(
      id,
      type,
      pattern,
      priority,
      order,
      hotCount,
      coolCount,
      lowQpsForMs,
      checkIntervalMs,
      regex,
      hotShare,
      0.0d,
      Mode.ACTIVE
    );
  }

  /** Creates an active rule with explicit share and surge thresholds. */
  public HotKeyRule(
    String id,
    MatchType type,
    String pattern,
    int priority,
    int order,
    long hotCount,
    long coolCount,
    long lowQpsForMs,
    long checkIntervalMs,
    @Nullable Pattern regex,
    double hotShare,
    double surgeRatio
  ) {
    this(
      id,
      type,
      pattern,
      priority,
      order,
      hotCount,
      coolCount,
      lowQpsForMs,
      checkIntervalMs,
      regex,
      hotShare,
      surgeRatio,
      Mode.ACTIVE
    );
  }

  /**
   * Precedence order: priority descending, match specificity ascending, pattern length descending,
   * then configuration declaration order ascending.
   */
  private static final Comparator<HotKeyRule> ORDER = Comparator.comparingInt(HotKeyRule::priority)
    .reversed()
    .thenComparingInt(rule -> rule.type().specificity())
    .thenComparing(Comparator.comparingInt((HotKeyRule rule) -> rule.pattern().length()).reversed())
    .thenComparingInt(HotKeyRule::order)
    // Two otherwise identical rules are only distinct objects; the id makes their order stable, so
    // a rule set built from a map cannot change the winning rule between runs.
    .thenComparing(HotKeyRule::id);

  /**
   * Validates required fields, enforces the flattened cool-down invariants, and compiles
   * {@link MatchType#REGEX} patterns once when not pre-compiled by the caller.
   *
   * @throws IllegalArgumentException if any required field is missing/invalid, the cool-down
   *                                  encoding is inconsistent, or the regex fails to compile
   */
  public HotKeyRule {
    if (id == null || id.isBlank()) {
      throw new IllegalArgumentException("rule id must not be blank");
    }
    if (pattern == null || pattern.isBlank()) {
      throw new IllegalArgumentException("rule '" + id + "' has a blank pattern");
    }
    if (type == null) {
      throw new IllegalArgumentException("rule '" + id + "' has no match type");
    }
    if (mode == null) {
      throw new IllegalArgumentException("rule '" + id + "' has no mode");
    }
    if (hotCount < 1L) {
      throw new IllegalArgumentException("rule '" + id + "' must promote on at least one access");
    }
    if (coolCount < 0L) {
      throw new IllegalArgumentException("rule '" + id + "' has a negative cool count");
    }
    if (lowQpsForMs < 0L) {
      throw new IllegalArgumentException("rule '" + id + "' has a negative low-QPS duration");
    }
    if (checkIntervalMs < 1L) {
      throw new IllegalArgumentException("rule '" + id + "' has a non-positive cool check interval");
    }
    if (coolCount == 0L && lowQpsForMs != 0L) {
      throw new IllegalArgumentException("rule '" + id + "' encodes COOL_FOR_EXPIRE but carries a low-QPS duration");
    }
    if (!Double.isFinite(hotShare) || hotShare < 0.0d || hotShare > 1.0d) {
      throw new IllegalArgumentException("rule '" + id + "' has invalid hotShare: " + hotShare);
    }
    if (hotShare == 0.0d) {
      // Canonicalize -0.0 to +0.0 so equals/hashCode match numeric zero.
      hotShare = 0.0d;
    }
    if (type == MatchType.EXACT && hotShare > 0.0d) {
      throw new IllegalArgumentException("rule '" + id + "' cannot set hotShare on an exact rule");
    }
    if (!Double.isFinite(surgeRatio) || (surgeRatio != 0.0d && surgeRatio <= 1.0d)) {
      throw new IllegalArgumentException("rule '" + id + "' has invalid surgeRatio: " + surgeRatio);
    }
    if (surgeRatio == 0.0d) {
      surgeRatio = 0.0d;
    }
    switch (type) {
      case REGEX -> {
        // Reuse a pre-compiled Pattern from configuration validation when supplied; compile here
        // otherwise so the record remains self-contained.
        if (regex == null) {
          regex = Pattern.compile(pattern);
        }
      }
      case EXACT, PREFIX -> {
        if (regex != null) {
          throw new IllegalArgumentException("rule '" + id + "' carries a compiled regex for a non-regex match");
        }
      }
    }
  }

  /** Tests whether {@code key} is selected by this rule. */
  public boolean matches(String key) {
    return type.matches(pattern, regex, key);
  }

  /** Returns {@code true} if {@code windowSum} meets or exceeds {@link #hotCount()}. */
  public boolean eligible(long windowSum) {
    return windowSum >= hotCount;
  }

  /**
   * Returns {@code true} if {@code windowSum} clears {@link #hotCount()} and, when enabled,
   * {@code ruleTotal * hotShare}.
   */
  public boolean eligible(long windowSum, long ruleTotal) {
    return eligible(windowSum, ruleTotal, 0.0d);
  }

  /**
   * Returns {@code true} if {@code windowSum} clears {@link #hotCount()}, {@code ruleTotal *
   * hotShare} when share mode is enabled, and {@code baseline * surgeRatio} when surge mode is
   * enabled.
   */
  public boolean eligible(long windowSum, long ruleTotal, double baseline) {
    return (
      windowSum >= hotCount &&
      (hotShare <= 0.0d || (double) windowSum >= (double) ruleTotal * hotShare) &&
      (surgeRatio <= 0.0d || (double) windowSum >= baseline * surgeRatio)
    );
  }

  /** Returns {@code true} when relative traffic-share gating is enabled. */
  public boolean hasShare() {
    return hotShare > 0.0d;
  }

  /** Returns {@code true} when EWMA baseline surge gating is enabled. */
  public boolean hasSurge() {
    return surgeRatio > 0.0d;
  }

  /** Returns the derived cool-down share proportional to {@code coolCount / hotCount}, or {@code 0.0}. */
  public double coolShare() {
    return hotShare > 0.0d && coolCount > 0L ? (hotShare * (double) coolCount) / (double) hotCount : 0.0d;
  }

  /**
   * Returns {@code true} if a LOW_QPS key sits below either {@link #coolCount()} or, in share mode
   * with positive rule traffic, {@code ruleTotal * coolShare()}.
   */
  public boolean belowCoolBand(long windowSum, long ruleTotal) {
    return (
      windowSum < coolCount ||
      (hotShare > 0.0d && ruleTotal > 0L && (double) windowSum < (double) ruleTotal * coolShare())
    );
  }

  /** Returns {@code true} when this rule evaluates exclusively on the shadow plane. */
  public boolean isShadow() {
    return mode == Mode.SHADOW;
  }

  /** Returns a copy of this rule switched to {@code targetMode}. */
  public HotKeyRule withMode(Mode targetMode) {
    return mode == targetMode
      ? this
      : new HotKeyRule(
          id,
          type,
          pattern,
          priority,
          order,
          hotCount,
          coolCount,
          lowQpsForMs,
          checkIntervalMs,
          regex,
          hotShare,
          surgeRatio,
          targetMode
        );
  }

  /** Returns a copy of this rule with declaration {@code newOrder}. */
  public HotKeyRule withOrder(int newOrder) {
    return order == newOrder
      ? this
      : new HotKeyRule(
          id,
          type,
          pattern,
          priority,
          newOrder,
          hotCount,
          coolCount,
          lowQpsForMs,
          checkIntervalMs,
          regex,
          hotShare,
          surgeRatio,
          mode
        );
  }

  /** Returns {@code true} if this rule cools on a fixed lifetime rather than a low-QPS dwell. */
  public boolean isExpire() {
    return coolCount == 0L;
  }

  /**
   * Computes the first cool-down check deadline for a newly promoted entry: one re-check interval
   * for {@code COOL_FOR_LOW_QPS}, or the fixed HOT lifetime for {@code COOL_FOR_EXPIRE}.
   *
   * @param nowMs promotion timestamp in monotonic milliseconds
   * @return deadline in monotonic milliseconds, saturated at {@link Long#MAX_VALUE}
   */
  public long firstDue(long nowMs) {
    return saturatedAdd(nowMs, checkIntervalMs);
  }

  /**
   * Computes the next re-check deadline for a {@code COOL_FOR_LOW_QPS} entry still below its band:
   * the earlier of the next periodic check and the dwell expiry deadline, both saturated to
   * prevent wrap-around into the past.
   *
   * @param nowMs      current monotonic timestamp in milliseconds
   * @param belowSince monotonic timestamp when the entry first dropped below {@link #coolCount()}
   * @return next deadline in monotonic milliseconds
   */
  public long nextDue(long nowMs, long belowSince) {
    return Math.min(saturatedAdd(nowMs, checkIntervalMs), saturatedAdd(belowSince, lowQpsForMs));
  }

  /**
   * Returns the canonical cool-down parameter summary used in {@link #definition()}:
   * {@code expire:<checkIntervalMs>} or
   * {@code low_qps:<coolCount>:<lowQpsForMs>:<checkIntervalMs>}.
   */
  private String describeCool() {
    return isExpire()
      ? "expire:" + checkIntervalMs
      : "low_qps:" + coolCount + ":" + lowQpsForMs + ":" + checkIntervalMs;
  }

  /**
   * Returns the length-prefixed canonical fingerprint text of all behavioural parameters
   * (excluding {@code order}, which is already encoded by the ordered list in {@link RuleSet}).
   */
  String definition() {
    String share = hasShare() ? "share:" + hotShare : "static";
    String surge = hasSurge() ? "surge:" + surgeRatio : "no-surge";
    return String.join(
      "|",
      id.length() + ":" + id,
      type.name(),
      pattern.length() + ":" + pattern,
      Integer.toString(priority),
      Long.toString(hotCount),
      describeCool(),
      share,
      surge,
      mode.name()
    );
  }

  /**
   * Adds a non-negative duration to a monotonic instant, saturating at {@link Long#MAX_VALUE}
   * instead of wrapping into the past.
   */
  private static long saturatedAdd(long instant, long positiveMs) {
    long sum = instant + positiveMs;
    return sum < instant ? Long.MAX_VALUE : sum;
  }

  /** Compares rules by {@link #ORDER}. */
  @Override
  public int compareTo(@NonNull HotKeyRule other) {
    return ORDER.compare(this, other);
  }

  /**
   * Compares all behavioural fields and {@link #order()}, deliberately excluding {@link #regex()}
   * because {@link Pattern} uses reference equality and is fully determined by {@code type} and
   * {@code pattern}.
   */
  @Override
  public boolean equals(@Nullable Object other) {
    return (
      this == other ||
      (other instanceof HotKeyRule that &&
        priority == that.priority &&
        order == that.order &&
        hotCount == that.hotCount &&
        coolCount == that.coolCount &&
        lowQpsForMs == that.lowQpsForMs &&
        checkIntervalMs == that.checkIntervalMs &&
        Double.compare(hotShare, that.hotShare) == 0 &&
        Double.compare(surgeRatio, that.surgeRatio) == 0 &&
        type == that.type &&
        mode == that.mode &&
        id.equals(that.id) &&
        pattern.equals(that.pattern))
    );
  }

  /** Computes a hash code consistent with {@link #equals(Object)}, excluding {@link #regex()}. */
  @Override
  public int hashCode() {
    int result = id.hashCode();
    result = 31 * result + type.hashCode();
    result = 31 * result + pattern.hashCode();
    result = 31 * result + priority;
    result = 31 * result + order;
    result = 31 * result + Long.hashCode(hotCount);
    result = 31 * result + Long.hashCode(coolCount);
    result = 31 * result + Long.hashCode(lowQpsForMs);
    result = 31 * result + Long.hashCode(checkIntervalMs);
    result = 31 * result + Double.hashCode(hotShare);
    result = 31 * result + Double.hashCode(surgeRatio);
    result = 31 * result + mode.hashCode();
    return result;
  }
}
