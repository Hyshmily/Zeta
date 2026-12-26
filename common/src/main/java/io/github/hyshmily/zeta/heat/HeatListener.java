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
package io.github.hyshmily.zeta.heat;

import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * A best-effort observer of heat lease changes, for metrics, audit and business bookkeeping.
 * Expose one or more Spring {@code @Bean}s (ordered by {@code @Order}) to observe cluster heat
 * state.
 *
 * <p><b>Observation only.</b> Unlike {@link HeatPolicy}, a listener receives no
 * {@link HeatContext}: it cannot load, warm, cancel or write anything, and returning from a
 * callback changes nothing. Many listeners may be registered; each applied or skipped decision
 * reaches every one of them.
 *
 * <p><b>Ordering.</b> A decision-driven callback runs on the per-key ordered dispatcher, so events
 * for one key arrive in the order the framework applied them, and a replaced dead lease's
 * {@code onCool} runs before the new lease's {@code onHot}. Different keys run concurrently.
 *
 * <p><b>Passive ends are asynchronous.</b> A lease that ends without a Worker COOL — evicted from
 * the bounded table, or found dead by a cluster-heat query — reports {@code onCool} on the lease
 * table's notification executor, which is also the executor Caffeine runs its own maintenance on.
 * That callback can therefore arrive after a newer {@code onHot} for the same key, and it must not
 * block: blocking it stalls the lease table's expiry and eviction work. Fold such an event by
 * {@link HeatLease#stamp()} — ignore it unless it names the lease the listener currently holds.
 *
 * <p><b>Loss.</b> The Worker broadcasts each decision once, and neither a lost HOT nor a lost COOL
 * is replayed or reconciled. Safety-critical business state must therefore carry its own timeout
 * instead of assuming a COOL will arrive.
 *
 * <pre>{@code
 * @Bean
 * HeatListener heatAuditListener(MeterRegistry meters) {
 *   ConcurrentHashMap<String, DecisionStamp> active = new ConcurrentHashMap<>();
 *   return new HeatListener() {
 *     @Override
 *     public void onHot(HotEvent event) {
 *       active.put(event.key(), event.stamp());
 *       if (event.newlyHot() && !event.fromSnapshot() && event.inPrefix("flash:")) {
 *         meters.counter("flash.hot.promotions").increment();
 *       }
 *     }
 *
 *     @Override
 *     public void onCool(CoolEvent event) {
 *       // Match by stamp so an asynchronous passive end never removes a newer lease.
 *       active.remove(event.key(), event.stamp());
 *     }
 *   };
 * }
 * }</pre>
 */
@SuppressWarnings("unused")
public interface HeatListener {
  /** Why a Worker HOT/COOL decision was skipped without changing the lease table. */
  enum SkipReason {
    /**
     * The resident lease stamp already outranks or duplicates the incoming decision: a stale
     * version, or an identical decision already applied.
     */
    VERSION_STALE,
    /**
     * A cross-node COOL conflicts with a live owner still routing to the key, so it is ignored
     * rather than ending a lease another incarnation owns.
     */
    GHOST_COOL,
    /** A later decision in the same batch superseded this one before application. */
    SUPERSEDED,
    /** The issuing Worker incarnation is dead or superseded in the health view. */
    INCARNATION_DEAD,
  }

  /**
   * Applied HOT lease transition handed to {@link #onHot(HotEvent)}.
   *
   * @param lease        the granted HOT lease (never {@code null})
   * @param newlyHot     whether this grant changed the key from cold to hot; {@code false} for a
   *                     repeat broadcast or a takeover that continued a live lease
   * @param fromSnapshot whether the decision was replayed from a connect-time {@code HotSnapshot}
   *                     rather than broadcast live
   */
  record HotEvent(HeatLease lease, boolean newlyHot, boolean fromSnapshot) {
    /**
     * Validates that {@code lease} is non-null.
     *
     * @throws NullPointerException when {@code lease} is {@code null}
     */
    public HotEvent {
      Objects.requireNonNull(lease, "lease");
    }

    /** Returns the business key from {@link #lease()}. */
    public String key() {
      return lease.key();
    }

    /** Returns the Worker decision stamp from {@link #lease()}. */
    public DecisionStamp stamp() {
      return lease.stamp();
    }

    /** Returns whether {@link #key()} starts with {@code prefix}. */
    public boolean inPrefix(String prefix) {
      return lease.inPrefix(prefix);
    }

    /** Strips {@code prefix} from {@link #key()} when it matches, or returns {@code null}. */
    public @Nullable String stripPrefix(String prefix) {
      return lease.stripPrefix(prefix);
    }
  }

  /**
   * Ended HOT lease transition handed to {@link #onCool(CoolEvent)}.
   *
   * @param lease        the lease that ended (never {@code null})
   * @param reason       why the lease ended (never {@code null})
   * @param fromSnapshot whether the end was derived from a connect-time {@code HotSnapshot}
   */
  record CoolEvent(HeatLease lease, HeatLease.EndReason reason, boolean fromSnapshot) {
    /**
     * Validates that {@code lease} and {@code reason} are non-null.
     *
     * @throws NullPointerException when {@code lease} or {@code reason} is {@code null}
     */
    public CoolEvent {
      Objects.requireNonNull(lease, "lease");
      Objects.requireNonNull(reason, "reason");
    }

    /** Returns the business key from {@link #lease()}. */
    public String key() {
      return lease.key();
    }

    /** Returns the Worker decision stamp from {@link #lease()}. */
    public DecisionStamp stamp() {
      return lease.stamp();
    }

    /** Returns whether {@link #key()} starts with {@code prefix}. */
    public boolean inPrefix(String prefix) {
      return lease.inPrefix(prefix);
    }

    /** Strips {@code prefix} from {@link #key()} when it matches, or returns {@code null}. */
    public @Nullable String stripPrefix(String prefix) {
      return lease.stripPrefix(prefix);
    }
  }

  /**
   * A HOT decision was applied to the lease table. Fires for every applied HOT, including a repeat
   * broadcast that renews a live lease, so a listener that counts "newly hot keys" must gate on
   * {@link HotEvent#newlyHot()} itself.
   *
   * <p><b>The lease, not the decision.</b> The applied lease carries the key, the stamp and the
   * grant time, which is what a listener records; the raw decision is what the lease table
   * <em>accepted</em>, and the two differ exactly where a listener would otherwise have to re-derive
   * the difference (a takeover replaced a dead lease, a snapshot replays a prior decision). A HOT
   * that the table refused never reaches this method — it reports {@link #onSkipped} instead — so
   * {@link HotEvent#lease()} is always a live grant.
   *
   * @param event the applied HOT lease transition
   */
  default void onHot(HotEvent event) {}

  /**
   * A live HOT lease ended. Fires only when there was a lease to end. A COOL that merely wrote its
   * tombstone — a key this node never held, or one already past its lease — fires neither this
   * method nor {@link #onSkipped}: the decision was applied (it advanced the tombstone) and had no
   * lease to report. {@link HeatPolicy#onCool(CoolContext)} still runs for it. The reason
   * distinguishes a cluster COOL from an incarnation death and a table eviction, so a listener can
   * tell "the cluster cooled it" from "we dropped the lease".
   *
   * <p><b>{@link CoolEvent#fromSnapshot()} is not a detail.</b> A lease ended by a connect-time
   * snapshot reconciliation was granted while this instance was disconnected, so the event is an
   * after-the-fact correction, not a transition observed in real time. Without the flag a listener
   * cannot tell "the cluster just cooled this" from "we just learned it was cooled while we were
   * away", and a business counter that treats them alike double-counts on every reconnect.
   *
   * @param event the ended HOT lease transition
   */
  default void onCool(CoolEvent event) {}

  /**
   * A HOT or COOL decision was refused before it could change the lease table. Nothing was applied,
   * so no {@link #onHot} or {@link #onCool} follows for the same decision.
   *
   * <p>For a refused HOT the reason is a stale version, a decision covered by a newer one in the
   * same batch, or an issuing incarnation already dead. For a refused COOL the reason is a stale
   * version, a ghost COOL from a previous Worker owner that would kill a lease a different, live
   * incarnation still owns, or a decision covered by a newer one in the same batch.
   *
   * @param decision the refused HOT or COOL decision
   * @param reason   why it was refused (never {@code null})
   */
  default void onSkipped(WorkerDecision decision, SkipReason reason) {}
}
