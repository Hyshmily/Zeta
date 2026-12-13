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
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Strategy SPI governing how this instance handles inbound peer cache-sync events.
 *
 * <p>A {@code SyncPolicy} is a pure decision layer: it inspects read-only facts in {@link Context}
 * and returns a decision ({@link Admission} or {@link ValueAction}), while the framework owns
 * per-key ordering, batch reduction, version guards, invalidation tombstones, clear watermarks,
 * dedup-flight cancellation, background loading, and exactly one terminal {@link SyncHook} callback
 * per event.
 *
 * <p><b>Lifecycle &amp; call order.</b>
 * <ol>
 *   <li>The framework reduces each granted per-key batch to one effective winner (superseded
 *       messages are reported directly to {@link SyncHook#onSkipped} as
 *       {@link SyncHook.SkipReason#COVERED_BY_NEWER_EVENT}).</li>
 *   <li>Cheap version-guard and tombstone checks filter out already-stale events before calling
 *       the policy.</li>
 *   <li>{@link #admit(Context)} runs on the per-key ordered dispatcher to admit, downgrade, or
 *       skip the event.</li>
 *   <li>For an admitted {@link SyncType#REFRESH}, the framework reloads the key on the dedicated
 *       refresh executor, re-checks staleness and cold-refresh policy, and calls
 *       {@link #settle(Context, Object)} with the resolved value. Unresolvable loads (missing
 *       loader, breaker open, timeout, null result, or loader error) never reach {@code settle};
 *       they degrade to local invalidation and fire {@link SyncHook#afterValueDegraded}.</li>
 * </ol>
 *
 * <p><b>Registration &amp; example.</b> Expose a Spring {@code @Bean} implementing this interface
 * to replace the default pass-through policy ({@code @ConditionalOnMissingBean}). Because
 * {@link Context}, {@link Admission}, and {@link ValueAction} are nested on this interface, they
 * are directly in scope inside implementations with no extra imports:
 *
 * <pre>{@code
 * @Bean
 * SyncPolicy customSyncPolicy() {
 *   return new SyncPolicy() {
 *     @Override
 *     public Admission admit(Context context) {
 *       SyncEvent event = context.event();
 *       if (event.isClear()) {
 *         return event.affectsPrefix("users:") ? Admission.PROCEED : Admission.SKIP;
 *       }
 *       // Avoid spending a source reload on peer REFRESH for cold keys; evict locally instead.
 *       if (event.isValue() && !context.isHot()) {
 *         return Admission.INVALIDATE_LOCAL;
 *       }
 *       return Admission.PROCEED;
 *     }
 *
 *     @Override
 *     public ValueAction settle(Context context, Object resolvedValue) {
 *       if (resolvedValue instanceof User user && user.isSoftDeleted()) {
 *         return ValueAction.INVALIDATE;
 *       }
 *       if (resolvedValue instanceof User user) {
 *         return ValueAction.apply(user.masked());
 *       }
 *       return ValueAction.apply(resolvedValue);
 *     }
 *   };
 * }
 * }</pre>
 *
 * <p><b>Failure containment.</b> Returning {@code null} or throwing an exception from either method
 * settles the event as {@link SyncHook.SkipReason#POLICY_FAILED} (while still applying any covered
 * {@code INVALIDATE} from the same batch so removed data is never left behind).
 */
public interface SyncPolicy {
  /**
   * Decides whether the effective sync event should proceed, downgrade to local invalidation, or be
   * skipped.
   *
   * <p>Runs on the per-key ordered sync dispatcher (never on the inbound network stream thread)
   * after the framework's version/tombstone pre-check. Keep implementations fast and non-blocking.
   *
   * <p><b>Effect of each {@link Admission}:</b>
   * <ul>
   *   <li>{@link Admission#PROCEED} — apply the event normally (reload for {@code REFRESH}, evict
   *       for {@code INVALIDATE}, sweep for clears).</li>
   *   <li>{@link Admission#INVALIDATE_LOCAL} — on {@link SyncType#REFRESH}, skip the loader and
   *       invalidate locally at the event's version (reporting
   *       {@link SyncHook.DegradeReason#DEGRADED_TO_INVALIDATE}); on {@link SyncType#INVALIDATE} or
   *       a clear, treated as {@link Admission#PROCEED} because those operations already remove
   *       local entries.</li>
   *   <li>{@link Admission#SKIP} — leave the local entry untouched and report
   *       {@link SyncHook.SkipReason#POLICY_REJECTED} (any covered {@code INVALIDATE} in the same
   *       batch still evicts locally).</li>
   * </ul>
   *
   * @param context read-only event, resident snapshot, heat state, and resolved key policy; never
   *                {@code null}
   * @return the admission decision; must not be {@code null}
   */
  default Admission admit(Context context) {
    return Admission.PROCEED;
  }

  /**
   * Settles the value resolved by a peer {@link SyncType#REFRESH} reload: write it (optionally
   * transformed), invalidate locally, or skip.
   *
   * <p>Runs on the dedicated refresh executor after the loader returns a non-null, cacheable value
   * and after post-load staleness and cold-refresh checks pass. When this method returns a
   * replacement object via {@link ValueAction#apply(Object)}, the framework re-checks
   * {@code CacheLoader.isCacheable} before committing at the event's version.
   *
   * @param context       read-only event, post-load resident snapshot, heat state, and key policy;
   *                      never {@code null}
   * @param resolvedValue the non-null value returned by the background loader
   * @return the commit action; must not be {@code null}
   */
  default ValueAction settle(Context context, Object resolvedValue) {
    return ValueAction.apply(resolvedValue);
  }

  /**
   * Read-only facts handed to {@link #admit(Context)} and {@link #settle(Context, Object)} for one
   * inbound sync event.
   *
   * <p>Mirrors {@link io.github.hyshmily.zeta.heat.HotKeyContext}'s read-only queries without
   * exposing any write handle, loader, or facade reference (preventing Spring bean cycles and
   * keeping policies pure). All queries are non-blocking and safe on dispatcher and refresh
   * threads.
   */
  interface Context {
    /**
     * Returns the effective sync event — the batch winner, already re-stamped to the version the
     * framework will apply if clock-drift repair ran.
     *
     * @return the effective event; never {@code null}
     */
    SyncEvent event();

    /**
     * Returns a read-only snapshot of the resident L1 entry for {@link SyncEvent#key()}, or
     * {@code null} when the key is absent or the event is a clear.
     *
     * <p>The snapshot is advisory and may include a logically expired entry (check
     * {@link #hasLiveEntry()} for servability); the framework re-checks every version and tombstone
     * guard atomically when applying the decision.
     *
     * @return the resident snapshot, or {@code null}
     */
    @Nullable
    EntryView entry();

    /**
     * Returns {@code true} when a live, servable entry is resident (present and not past its hard
     * TTL). Always {@code false} for clear events.
     *
     * @return {@code true} when {@link #entry()} is non-null and not logically expired
     */
    default boolean hasLiveEntry() {
      return EntryView.isLive(entry());
    }

    /**
     * Returns {@code true} when this node's local TopK sketch currently holds the event's key.
     * Always {@code false} for clear events.
     *
     * @return whether the key is locally hot
     */
    boolean isLocalHot();

    /**
     * Returns {@code true} when a live Worker heat lease currently holds the event's key. Always
     * {@code false} for clear events or standalone deployments without a Worker cluster.
     *
     * @return whether the key holds an active cluster lease
     */
    boolean isClusterHot();

    /**
     * Returns {@code true} when either {@link #isLocalHot()} or {@link #isClusterHot()} is true,
     * checking the cheap local sketch first. Always {@code false} for clear events.
     *
     * @return whether the key is hot locally or cluster-wide
     */
    default boolean isHot() {
      return isLocalHot() || isClusterHot();
    }

    /**
     * Returns {@code true} when a local keep-warm renewal task is currently armed for the event's
     * key. Always {@code false} for clear events or when warming is not configured.
     *
     * @return whether a renewal task is armed for the key
     */
    boolean isKeepWarmArmed();

    /**
     * Returns the read-only effective policy projection (TTL contract, warm triggers, trigger
     * sources, loader presence, and global warm switch) resolved for {@link SyncEvent#key()}.
     *
     * <p>For {@link SyncType#INVALIDATE_PREFIX}, the prefix itself is resolved through the same
     * exact-then-longest-prefix-then-default lookup so policies can inspect the swept family's
     * declaration. Returns {@code null} only for {@link SyncType#INVALIDATE_ALL}, which names no
     * key or prefix.
     *
     * @return the resolved policy view, or {@code null} for {@link SyncType#INVALIDATE_ALL}
     */
    @Nullable
    KeyPolicyView policy();
  }

  /**
   * Admission verdict returned by {@link #admit(Context)} before any {@link SyncType#REFRESH}
   * reload executes.
   */
  enum Admission {
    /** Continue with the normal sync pipeline for this event. */
    PROCEED,

    /**
     * On {@link SyncType#REFRESH}, skip the loader and invalidate the local entry at the event's
     * version; on {@link SyncType#INVALIDATE} or clear events, treated identically to
     * {@link #PROCEED}.
     */
    INVALIDATE_LOCAL,

    /** Leave the local entry untouched and report {@link SyncHook.SkipReason#POLICY_REJECTED}. */
    SKIP,
  }

  /**
   * Post-load settlement action returned by {@link #settle(Context, Object)} for a resolved peer
   * {@link SyncType#REFRESH} value.
   *
   * <p>Use {@link #apply(Object)}, {@link #INVALIDATE}, or {@link #SKIP}. Sealed so pattern
   * matching over all three outcomes is exhaustive.
   */
  sealed interface ValueAction permits ValueAction.Apply, ValueAction.Invalidate, ValueAction.Skip {
    /**
     * Commit {@code value} into L1 at the event's version (preserving resident TTLs or applying the
     * key's static TTL contract for a prewarmable absent key).
     *
     * @param value the value to write; must not be {@code null}
     */
    record Apply(Object value) implements ValueAction {
      public Apply {
        Objects.requireNonNull(value, "value must not be null");
      }
    }

    /**
     * Discard the resolved value and apply a versioned local invalidation instead (reporting
     * {@link SyncHook.DegradeReason#DEGRADED_TO_INVALIDATE}). Use the singleton
     * {@link #INVALIDATE}.
     */
    final class Invalidate implements ValueAction {

      private Invalidate() {}

      @Override
      public String toString() {
        return "Invalidate";
      }
    }

    /**
     * Leave the local entry untouched and report {@link SyncHook.SkipReason#POLICY_REJECTED}. Use
     * the singleton {@link #SKIP}.
     */
    final class Skip implements ValueAction {

      private Skip() {}

      @Override
      public String toString() {
        return "Skip";
      }
    }

    /** Singleton {@link Invalidate} action: discard the loaded value and invalidate locally. */
    ValueAction INVALIDATE = new Invalidate();

    /** Singleton {@link Skip} action: leave the local entry untouched. */
    ValueAction SKIP = new Skip();

    /**
     * Creates an {@link Apply} action that writes {@code value} at the event's version.
     *
     * @param value the value to write; must not be {@code null}
     * @return the apply action
     * @throws NullPointerException when {@code value} is {@code null}
     */
    static ValueAction apply(Object value) {
      return new Apply(value);
    }
  }
}
