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

/**
 * The single replaceable strategy for what a heat lease change does to this instance's data plane.
 * Expose a Spring {@code @Bean} to replace the default; autoconfiguration backs off with
 * {@code @ConditionalOnMissingBean}, so the first bean wins.
 *
 * <p>The framework has already applied the decision to its lease table when a callback runs, and
 * the callbacks are purely observational: a policy cannot change whether a lease exists, and it
 * cannot write an entry or a deadline. What it may do is spend a background load
 * ({@link HotContext#prewarm()},
 * {@link HotContext#prewarm(io.github.hyshmily.zeta.CacheLoader)},
 * {@link HotContext#renew()}), arm a local renewal ({@link HotContext#armKeepWarm()}) or drop one
 * the key's policy no longer authorizes ({@link CoolContext#cancelKeepWarmIfCold()}).
 *
 * <p>Both callbacks receive the applied decision's context, which carries the event facts
 * ({@link HotContext#decision()}, {@link HotContext#newlyHot()}, {@link HotContext#fromSnapshot()},
 * the granted and ended leases) and the guarded operations. A new per-decision fact is a context
 * getter, never another callback parameter.
 *
 * <p>A policy runs on the ordered per-key decision dispatcher: calls for one key are serialized,
 * different keys run concurrently, and a blocking call stalls every key behind it. Keep the body
 * short and non-blocking; the loads themselves are asynchronous and return a future.
 *
 * <pre>{@code
 * @Bean
 * HeatPolicy heatPolicy(ProductRepository products) {
 *   return new HeatPolicy() {
 *     @Override
 *     public void onHot(HotContext ctx) {
 *       if (!ctx.newlyHot()) {
 *         return; // ignore repeat broadcasts over an already-live lease
 *       }
 *       if (ctx.hasLiveEntry()) {
 *         ctx.armKeepWarm();
 *       } else if (!ctx.fromSnapshot() && ctx.inPrefix("products:")) {
 *         String productId = ctx.key().substring("products:".length());
 *         ctx.prewarm(() -> products.findById(productId));
 *       }
 *     }
 *
 *     @Override
 *     public void onCool(CoolContext ctx) {
 *       ctx.cancelKeepWarmIfCold();
 *     }
 *   };
 * }
 * }</pre>
 */
public interface HeatPolicy {
  /** Shared default policy returned by {@link #defaults()}. */
  HeatPolicy DEFAULT = new HeatPolicy() {};

  /** Returns the shared default heat policy. */
  static HeatPolicy defaults() {
    return DEFAULT;
  }

  /**
   * Called after a valid HOT lease is installed, on the ordered decision dispatcher thread.
   *
   * <p>The default separates the two situations the decision can describe: an absent key is
   * prewarmed through the key's own policy, while a live resident has a renewal armed for it. A
   * repeated HOT over the same lease is not a new heat event and does nothing at all.
   *
   * <p>A connect-time snapshot still arms the renewal of a live resident: the key may have been read
   * while this instance was disconnected, so the lease arrives with a resident but no task. It never
   * prewarms, though — a snapshot repeats the whole hot set at once, and loading all of it on every
   * reconnect is the stampede the snapshot is supposed to avoid.
   *
   * @param context the applied decision facts and guarded operations (never {@code null})
   */
  default void onHot(HotContext context) {
    if (!context.newlyHot()) {
      // A repeat broadcast over a live lease is not a new heat event: it must not arm a second
      // renewal and must not cold-load a key that expired under the lease.
      return;
    }
    if (context.hasLiveEntry()) {
      context.armKeepWarm();
    } else if (!context.fromSnapshot()) {
      context.prewarm();
    }
  }

  /**
   * Called after a COOL decision is applied (including tombstone-only updates), on the ordered
   * decision dispatcher thread. The decision is applied even when this node never held a HOT lease,
   * so this hook reports "the cluster no longer considers the key hot" rather than "a live lease
   * just ended"; {@link HeatListener#onCool(HeatListener.CoolEvent)} is the lease-end observer. A
   * policy that cleans up state it created in {@code onHot} must track whether it created one — or
   * read {@link CoolContext#endedLease()}.
   *
   * <p>The default cancels a renewal task only when the key's keep-warm trigger no longer accepts
   * any live heat signal, so a locally hot key with {@code keepWarm = LOCAL}/{@code ANY} keeps its
   * task. A COOL never evicts the resident and never shortens a deadline.
   *
   * @param context the applied decision facts and guarded operations (never {@code null})
   */
  default void onCool(CoolContext context) {
    context.cancelKeepWarmIfCold();
  }
}
