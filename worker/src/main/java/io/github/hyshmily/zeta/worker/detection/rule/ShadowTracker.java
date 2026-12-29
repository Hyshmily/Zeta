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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiConsumer;
import org.jspecify.annotations.Nullable;

/**
 * Isolated, seat-bounded state table for {@link RuleMode#SHADOW} rule evaluation.
 *
 * <p>Shadow entries never enter {@link HotKeyRegistry}, {@code CoolingWheels}, {@code HE}, or wire
 * broadcasts. Ingest threads pay only a lock-free {@link #isHot(String)} map lookup when a key is
 * already shadow-hot; all cooling checks run exclusively on
 * {@link #sweep(long, HotKeyRegistry.WindowProbe, RuleResolver.View)}.
 *
 * <p>Seat conservation holds at every quiescent point: {@code availableSeats() + activeCount() == capacity()}.
 * Removal commits through identity-matched {@code entries.remove(key, entry)} under the entry monitor
 * before releasing the permit, so a sweep and a reload eviction cannot release the same seat twice.
 *
 * <p>design decisions: worker detection
 */
@Internal
public final class ShadowTracker {

  private static final long NOT_BELOW = Long.MAX_VALUE;
  private static final long MAX_SWEEP_MS = 1_000L;

  private final ConcurrentHashMap<String, AtomicInteger> activeByRule = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, ShadowEntry> entries = new ConcurrentHashMap<>();
  private final LongAdder rejected = new LongAdder();
  private final Semaphore permits;
  private final int capacity;

  /**
   * Creates a shadow tracker capped at {@code capacity} concurrent shadow-hot keys.
   *
   * @param capacity maximum concurrent shadow-hot seats ({@code >= 1})
   */
  public ShadowTracker(int capacity) {
    if (capacity < 1) {
      throw new IllegalArgumentException("shadow capacity must be >= 1, got " + capacity);
    }
    this.capacity = capacity;
    this.permits = new Semaphore(capacity, false);
  }

  /** Returns the shadow sweep cadence for a tenant window ({@code min(1000ms, windowMs)}). */
  public static long sweepPeriodMs(long windowMs) {
    return Math.min(MAX_SWEEP_MS, Math.max(1L, windowMs));
  }

  /** Lock-free check for whether {@code key} currently holds a shadow-hot seat. */
  public boolean isHot(String key) {
    return entries.containsKey(key);
  }

  /**
   * Attempts to promote {@code key} under a {@link RuleMode#SHADOW} {@code binding}.
   *
   * <p>Returns {@code false} immediately when the key is already shadow-hot, when the binding is
   * stale relative to {@code view}, or when no shadow seat is available.
   */
  public boolean promote(String key, RuleBinding binding, RuleResolver.View view) {
    if (!binding.isShadow() || entries.containsKey(key) || !view.retainsShadowMatcher(binding)) {
      return false;
    }
    if (!permits.tryAcquire()) {
      rejected.increment();
      return false;
    }
    ShadowEntry entry = new ShadowEntry(key, binding, TimeSource.monotonicMillis());
    synchronized (entry) {
      if (entries.putIfAbsent(key, entry) != null) {
        permits.release();
        return false;
      }
      incrementActive(binding.rule().id());
      binding.recordPromotion();
    }
    return true;
  }

  /**
   * Evaluates due shadow entries using the same {@code LOW_QPS} dwell and {@code EXPIRE} semantics
   * as {@link HotKeyRegistry}, short-circuiting immediately when empty.
   *
   * @param nowMonoMs   monotonic timestamp for the sweep pass
   * @param windowProbe read-only sliding-window probe
   * @param view        current published rule-resolution view
   */
  public void sweep(long nowMonoMs, HotKeyRegistry.WindowProbe windowProbe, RuleResolver.View view) {
    if (entries.isEmpty()) {
      return;
    }
    for (ShadowEntry entry : entries.values()) {
      synchronized (entry) {
        if (entry.retired) {
          continue;
        }
        if (!view.retainsShadowMatcher(entry.binding)) {
          removeLocked(entry, false);
          continue;
        }
        if (nowMonoMs < entry.nextCheckAt) {
          continue;
        }
        HotKeyRule rule = entry.binding.rule();
        if (rule.isExpire()) {
          removeLocked(entry, true);
          continue;
        }
        long currentSum = windowProbe.windowSumAt(entry.key, nowMonoMs);
        long ruleTotal = rule.hasShare() ? entry.binding.trafficSumAt(nowMonoMs) : 0L;
        if (!rule.belowCoolBand(currentSum, ruleTotal)) {
          entry.nextCheckAt = rule.firstDue(nowMonoMs);
          entry.belowSince = NOT_BELOW;
          continue;
        }
        long belowSince = entry.belowSince == NOT_BELOW ? nowMonoMs : entry.belowSince;
        if (nowMonoMs - belowSince >= rule.lowQpsForMs()) {
          removeLocked(entry, true);
          continue;
        }
        entry.belowSince = belowSince;
        entry.nextCheckAt = rule.nextDue(nowMonoMs, belowSince);
      }
    }
  }

  /**
   * Evicts shadow entries whose rule was removed, flipped to {@link RuleMode#ACTIVE}, or changed
   * matcher {@code (type, pattern)} without inflating {@code shadow.cooled}.
   */
  public void evictInvalidated(RuleResolver.View nextView) {
    if (entries.isEmpty()) {
      return;
    }
    for (ShadowEntry entry : entries.values()) {
      synchronized (entry) {
        if (!entry.retired && !nextView.retainsShadowMatcher(entry.binding)) {
          removeLocked(entry, false);
        }
      }
    }
  }

  /** Returns the total number of shadow-hot keys across all shadow rules. */
  public int activeCount() {
    return entries.size();
  }

  /** Returns the number of shadow-hot keys currently bound to {@code ruleId}. */
  public int activeCount(String ruleId) {
    AtomicInteger count = activeByRule.get(ruleId);
    return count == null ? 0 : count.get();
  }

  /** Returns the shadow seat capacity. */
  public int capacity() {
    return capacity;
  }

  /** Returns cumulative shadow promotions refused because every shadow seat was taken. */
  public long rejected() {
    return rejected.sum();
  }

  /** Returns the shadow rule id currently holding {@code key}, or {@code null} if not shadow-hot. */
  public @Nullable String hotRuleId(String key) {
    ShadowEntry entry = entries.get(key);
    return entry == null ? null : entry.binding.rule().id();
  }

  /** Visits every live {@code (key, ruleId)} pair in a weakly consistent pass. */
  public void forEachHot(BiConsumer<String, String> visitor) {
    entries.forEach((key, entry) -> visitor.accept(key, entry.binding.rule().id()));
  }

  /** Returns a snapshot of {@code key -> ruleId} for diagnostic diffing. */
  public Map<String, String> hotKeyRules() {
    if (entries.isEmpty()) {
      return Map.of();
    }
    Map<String, String> copy = new LinkedHashMap<>();
    forEachHot(copy::put);
    return copy;
  }

  /** Returns free shadow seats; {@code availableSeats() + activeCount() == capacity()} at quiescence. */
  int availableSeats() {
    return permits.availablePermits();
  }

  @GuardedBy("entry")
  private void removeLocked(ShadowEntry entry, boolean countCool) {
    if (!entries.remove(entry.key, entry)) {
      return;
    }
    entry.retired = true;
    permits.release();
    decrementActive(entry.binding.rule().id());
    if (countCool) {
      entry.binding.recordCool();
    }
  }

  private void incrementActive(String ruleId) {
    activeByRule.compute(ruleId, (ignored, existing) -> {
      AtomicInteger counter = existing != null ? existing : new AtomicInteger();
      counter.incrementAndGet();
      return counter;
    });
  }

  private void decrementActive(String ruleId) {
    activeByRule.computeIfPresent(ruleId, (ignored, existing) -> existing.decrementAndGet() <= 0 ? null : existing);
  }

  private static final class ShadowEntry {

    final RuleBinding binding;
    final String key;

    @GuardedBy("this")
    long belowSince = NOT_BELOW;

    @GuardedBy("this")
    long nextCheckAt;

    @GuardedBy("this")
    boolean retired;

    ShadowEntry(String key, RuleBinding binding, long nowMs) {
      this.key = key;
      this.binding = binding;
      this.nextCheckAt = binding.rule().firstDue(nowMs);
    }
  }
}
