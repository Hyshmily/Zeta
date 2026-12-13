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
package io.github.hyshmily.zeta.sync.local;

import io.github.hyshmily.zeta.cache.EntryView;
import java.util.List;

/**
 * Terminal observer SPI for inbound peer cache-sync outcomes ({@link SyncType#REFRESH},
 * {@link SyncType#INVALIDATE}, and clear sweeps).
 *
 * <p>Expose one or more Spring {@code @Bean}s implementing this interface to record metrics, audit
 * logs, or custom diagnostics; all registered hooks run in iteration order. Every method is a
 * {@code default} no-op so implementations override only what they observe. Exceptions thrown by a
 * hook are logged and swallowed so one failing observer cannot affect L1 state or later hooks.
 *
 * <p><b>Exactly-one terminal callback contract.</b> Every event admitted into the ordered sync
 * dispatcher reaches exactly one method on each hook:
 * <ul>
 *   <li>{@link #afterValueApplied(SyncEvent, EntryView)} — a peer {@code REFRESH} wrote a value.</li>
 *   <li>{@link #afterValueDegraded(SyncEvent, DegradeReason, DegradeEffect)} — a peer
 *       {@code REFRESH} collapsed into a versioned local invalidation (hard removal or soft-expire
 *       close of a hot entry).</li>
 *   <li>{@link #afterInvalidate(SyncEvent)} — a peer {@code INVALIDATE} took effect.</li>
 *   <li>{@link #afterClear(List, int)} — a granted clear batch completed its sweep.</li>
 *   <li>{@link #onSkipped(SyncEvent, SkipReason)} — the event produced no effect (stale version,
 *       tombstone/watermark coverage, superseded in-batch, or policy skip/failure).</li>
 * </ul>
 *
 * <p><b>Threading.</b> Non-load callbacks run on the per-key ordered sync dispatcher; post-load
 * {@link SyncType#REFRESH} callbacks ({@code afterValueApplied}, {@code afterValueDegraded}, and
 * post-load {@code onSkipped}) run on the dedicated refresh executor. Callbacks never run on the
 * inbound network stream thread. Events refused by a saturated dispatcher execute inline
 * {@code fallbackEvict} without firing hooks so stream delivery is never stalled.
 *
 * <p><b>Example.</b> Because {@link DegradeReason}, {@link DegradeEffect}, and {@link SkipReason}
 * are nested on this interface, they are directly in scope inside implementations:
 *
 * <pre>{@code
 * @Bean
 * SyncHook syncAuditHook(MeterRegistry meters) {
 *   return new SyncHook() {
 *     @Override
 *     public void afterValueDegraded(SyncEvent event, DegradeReason reason, DegradeEffect effect) {
 *       meters.counter(
 *         "app.sync.degraded",
 *         "reason", reason.name(),
 *         "effect", effect.name()
 *       ).increment();
 *     }
 *
 *     @Override
 *     public void afterClear(List<SyncEvent> clears, int affectedEntries) {
 *       if (clears.stream().anyMatch(e -> e.affectsPrefix("users:"))) {
 *         meters.counter("app.sync.users.cleared").increment(affectedEntries);
 *       }
 *     }
 *
 *     @Override
 *     public void onSkipped(SyncEvent event, SkipReason reason) {
 *       if (reason == SkipReason.POLICY_FAILED) {
 *         log.warn("Sync policy failed for key={}", event.key());
 *       }
 *     }
 *   };
 * }
 * }</pre>
 */
public interface SyncHook {
  /**
   * Called after a peer {@link SyncType#REFRESH} wrote a reloaded value into L1.
   *
   * @param event the applied event ({@code event.type() == SyncType.REFRESH})
   * @param entry read-only snapshot of the committed entry; never {@code null}
   */
  default void afterValueApplied(SyncEvent event, EntryView entry) {}

  /**
   * Called after a peer {@link SyncType#REFRESH} was applied as a versioned local invalidation
   * instead of writing a value (because no value was resolved, the key was not cold-prewarmable, or
   * the policy requested local invalidation).
   *
   * <p>{@code reason} explains why the value path collapsed, while {@code effect} reports whether
   * the resident was hard-removed ({@link DegradeEffect#REMOVED}, causing the next read to miss) or
   * softly closed ({@link DegradeEffect#SOFT_EXPIRED}, keeping a hot entry serving stale until its
   * hard TTL while background refresh retries).
   *
   * @param event  the degraded {@code REFRESH} event
   * @param reason why no value was written
   * @param effect whether the resident was hard-removed or soft-expired
   */
  default void afterValueDegraded(SyncEvent event, DegradeReason reason, DegradeEffect effect) {}

  /**
   * Called after a peer {@link SyncType#INVALIDATE} was applied locally.
   *
   * @param event the applied invalidation event
   */
  default void afterInvalidate(SyncEvent event) {}

  /**
   * Called once per granted clear batch after its table sweep completes.
   *
   * <p>{@code clears} contains every effective clear event applied in that sweep, each stamped at
   * the watermark actually applied (a covering stamp or local drift replacement when applicable).
   * Skipped clears are reported individually via {@link #onSkipped(SyncEvent, SkipReason)} and do
   * not appear in this list.
   *
   * @param clears          unmodifiable non-empty list of effective clear events
   * @param affectedEntries number of live resident entries removed by the sweep
   */
  default void afterClear(List<SyncEvent> clears, int affectedEntries) {}

  /**
   * Called when a sync event produced no applied effect on L1.
   *
   * @param event  the skipped or superseded event
   * @param reason why no effect was applied
   */
  default void onSkipped(SyncEvent event, SkipReason reason) {}

  /**
   * Why a sync event produced no effect at all, reported through
   * {@link #onSkipped(SyncEvent, SkipReason)}.
   *
   * <p>Events that collapsed into a local invalidation instead of doing nothing report
   * {@link DegradeReason} through {@link #afterValueDegraded(SyncEvent, DegradeReason, DegradeEffect)}.
   */
  enum SkipReason {
    /** A live resident entry already carries an equal (for REFRESH) or strictly newer version. */
    VERSION_STALE,

    /** A per-key tombstone or a table/prefix clear watermark already covers the event's version. */
    INVALIDATION_TOMBSTONE,

    /** A newer or higher-priority event in the same batch or refresh slot superseded this one. */
    COVERED_BY_NEWER_EVENT,

    /** {@link SyncPolicy} returned {@link SyncPolicy.Admission#SKIP} or {@link SyncPolicy.ValueAction#SKIP}. */
    POLICY_REJECTED,

    /** {@link SyncPolicy} returned {@code null} or threw an exception; settled safely as a skip. */
    POLICY_FAILED,
  }

  /**
   * Why a peer {@link SyncType#REFRESH} collapsed into a versioned local invalidation, reported
   * through {@link #afterValueDegraded(SyncEvent, DegradeReason, DegradeEffect)}.
   */
  enum DegradeReason {
    /** The key's resolved policy declares no background loader. */
    NO_LOADER,

    /** The background loader returned {@code null}. */
    VALUE_NOT_FOUND,

    /** {@code CacheLoader.isCacheable} declined (or threw for) the loaded or transformed value. */
    VALUE_DECLINED_BY_LOADER,

    /** {@link SyncPolicy} requested {@link SyncPolicy.Admission#INVALIDATE_LOCAL} or {@link SyncPolicy.ValueAction#INVALIDATE}. */
    DEGRADED_TO_INVALIDATE,

    /** The key is absent (or expired before commit) and not eligible for cold prewarm. */
    ABSENT_NOT_PREWARMABLE,

    /** The async refresh executor rejected submission under backpressure. */
    REFRESH_REJECTED,

    /** The key's circuit breaker denied the reload, so the origin source was not queried. */
    REFRESH_SUPPRESSED_BREAKER,

    /** The background reload exceeded its configured timeout budget. */
    REFRESH_TIMEOUT,

    /** The background reload failed with an exception or executor shutdown interruption. */
    REFRESH_FAILED,
  }

  /**
   * Local state change applied when a peer {@link SyncType#REFRESH} degrades to invalidation.
   */
  enum DegradeEffect {
    /** The resident entry was removed at the event's version; the next read misses to origin. */
    REMOVED,

    /**
     * A hot resident with a soft TTL had its soft window closed instead of being deleted; it keeps
     * serving stale until its hard TTL while background refresh retries.
     */
    SOFT_EXPIRED,
  }
}
