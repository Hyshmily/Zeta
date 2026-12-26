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

import io.github.hyshmily.zeta.CacheLoader;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * The framework-guarded operations a {@link HeatPolicy} may request for one applied HOT decision,
 * plus the read-only facts that decision settled. {@link #lease()} is guaranteed non-null.
 *
 * <p><b>Lifecycle.</b> One instance belongs to one applied HOT and is created on the ordered
 * decision dispatcher thread; it is never reused or cached across decisions. A policy may keep the
 * reference, and the facts it exposes stay frozen at that decision, while the entry and heat
 * queries answer for the moment they are called.
 *
 * <p><b>What it cannot do.</b> The context has no write handle: it cannot put, evict or rewrite a
 * TTL, and no operation records an access, so a background load or a renewal never manufactures
 * heat on the node that spent it. Every action re-checks the key's policy itself; a caller cannot
 * bypass a {@code keepWarm = OFF} declaration through this interface. It also exposes no raw
 * {@link CacheLoader} for the same reason it exposes no write: a policy that called
 * {@code loader.reload} directly would block the ordered dispatcher for every other key behind it
 * and bypass SingleFlight, the limiter, the breaker and the version guard.
 *
 * <p><b>Where the policy lives.</b> Eligibility is answered by the action, not by a companion
 * predicate: every load-returning method completes with a {@link WarmOutcome} that names exactly why
 * it did or did not store a value, and {@link #armKeepWarm()} returns whether a task was armed, so a
 * caller branches on the outcome instead of re-deriving the framework's gates and drifting from
 * them.
 *
 * <p><b>Threading.</b> Every method is called on the decision dispatcher thread (or on the thread
 * that performs the cancellation, for {@link CoolContext#cancelKeepWarmIfCold()} on the COOL side).
 * The loads
 * are asynchronous and return a {@link CompletionStage}; a policy must not block on I/O here. A
 * stage completes on whichever thread finished the load, so a callback chained onto it runs there —
 * {@link #armKeepWarm()} is safe from any thread, which is what makes
 * {@link #prewarmAndArmKeepWarm()} a correct one-liner — and its {@link WarmArmOutcome} reports the
 * arming beside the load, because the two can disagree.
 *
 * <pre>{@code
 * @Bean
 * HeatPolicy customPolicy() {
 *   return new HeatPolicy() {
 *     @Override
 *     public void onHot(HotContext ctx) {
 *       if (!ctx.newlyHot()) {
 *         return;
 *       }
 *       if (ctx.inPrefix("users:") && !ctx.fromSnapshot()) {
 *         ctx.prewarmAndArmKeepWarm().thenAccept(res ->
 *           log.debug("key={} outcome={} armed={}", ctx.key(), res.outcome(), res.keepWarmArmed())
 *         );
 *       } else if (ctx.hasLiveEntry()) {
 *         ctx.armKeepWarm();
 *       }
 *     }
 *   };
 * }
 * }</pre>
 */
public non-sealed interface HotContext extends HeatContext {
  /**
   * The live HOT lease installed by this decision: its owner, epoch and version the grant settled
   * at, and the instant this node observed it. Never {@code null} — only a HOT decision that the
   * lease table accepted produces a {@code HotContext}.
   *
   * @return the granted lease
   */
  HeatLease lease();

  /**
   * Whether this grant changed the key from cold to hot. {@code false} for a repeated HOT over a
   * live lease, so a policy uses it to avoid spending a load on a rebroadcast.
   *
   * @return whether this grant is the key's first
   */
  boolean newlyHot();

  /**
   * The previous dead-incarnation lease this grant replaced, or {@code null} when the key was cold
   * or the previous owner was still live. Lets a policy observe a takeover without re-deriving it
   * from the lease table.
   *
   * @return the replaced lease, or {@code null}
   */
  @Nullable
  HeatLease replacedLease();

  /**
   * Load a missing entry through the key's declared loader and static TTL, and store it. The
   * framework allocates the pre-read stamp, applies the invalidation and version guards, spends the
   * shared background budget, and never records an access for the load.
   *
   * <p>A refusal names its gate in the returned outcome: {@link WarmOutcome#ALREADY_RESIDENT} for a
   * live resident, {@link WarmOutcome#NO_LOADER} when the key resolves to no loader,
   * {@link WarmOutcome#TRIGGER_REJECTED} when the prewarm trigger does not accept the key, and
   * {@link WarmOutcome#DISABLED} when the global warm switch is off. It never arms keep-warm: a
   * resident key that should be renewed is {@link #armKeepWarm()}'s job.
   *
   * @return a {@link CompletionStage} carrying the terminal outcome; synchronous refusals return an
   *         already-completed stage
   */
  CompletionStage<WarmOutcome> prewarm();

  /**
   * Load a missing entry through a caller-supplied loader and store it under the key's static TTL
   * (the pattern's declared baseline, or the global default). The prewarm trigger is deliberately
   * not consulted: a policy that reaches this method has already decided to spend the load.
   *
   * <p>The loader must be safe to call without the original invocation (no request-scoped state)
   * and must not block the dispatcher thread. It receives the <b>business</b> key, exactly as
   * {@link #key()} reports it; a policy that already holds the argument it built the key from
   * should prefer {@link #prewarm(Supplier)}.
   *
   * <p>Like {@link #prewarm()}, it never arms keep-warm: the store is a prewarm, not a renewal.
   *
   * @param loader the warmable loader; it is invoked with the business key
   * @return a {@link CompletionStage} carrying the terminal outcome
   * @throws NullPointerException when {@code loader} is {@code null}
   */
  CompletionStage<WarmOutcome> prewarm(CacheLoader<?> loader);

  /**
   * Load a missing entry through a caller-supplied supplier and store it under the key's static TTL
   * — the key-free form of {@link #prewarm(CacheLoader)}.
   *
   * <p>A loader is handed the business key and a supplier is not, which is the whole difference: a
   * policy that closed over the argument it already had does not need the key again, and the lambda
   * it writes should not carry an argument it never reads.
   *
   * <p>The supplier must be safe to call without the original invocation (no request-scoped state)
   * and must not block the dispatcher thread. Like every prewarm it never arms keep-warm.
   *
   * @param loader the warmable supplier, invoked with no argument
   * @return a {@link CompletionStage} carrying the terminal outcome
   * @throws NullPointerException when {@code loader} is {@code null}
   */
  default CompletionStage<WarmOutcome> prewarm(Supplier<?> loader) {
    return prewarm(CacheLoader.supplying(loader));
  }

  /**
   * Reload the resident entry through the key's loader and re-arm both of its declared lifetimes,
   * immediately instead of waiting for the renewal scheduler.
   *
   * @return a {@link CompletionStage} carrying the terminal outcome ({@link WarmOutcome#ABSENT_OR_EXPIRED}
   *         when nothing is resident)
   */
  CompletionStage<WarmOutcome> renew();

  /**
   * Reload the resident entry through {@code loader} and re-arm both of its declared lifetimes. The
   * loader receives the business key, exactly as {@link #prewarm(CacheLoader)} documents.
   *
   * @param loader the loader to reload through
   * @return a {@link CompletionStage} carrying the terminal outcome
   * @throws NullPointerException when {@code loader} is {@code null}
   */
  CompletionStage<WarmOutcome> renew(CacheLoader<?> loader);

  /**
   * Reload the resident entry through a caller-supplied supplier and re-arm both of its declared
   * lifetimes — the key-free form of {@link #renew(CacheLoader)}.
   *
   * <p>The supplier must be safe to call without the original invocation and must not block the
   * dispatcher thread.
   *
   * @param loader the loader to reload through, invoked with no argument
   * @return a {@link CompletionStage} carrying the terminal outcome
   * @throws NullPointerException when {@code loader} is {@code null}
   */
  default CompletionStage<WarmOutcome> renew(Supplier<?> loader) {
    return renew(CacheLoader.supplying(loader));
  }

  /**
   * Arm this key's local renewal when it is resident, the key resolves to a loader, and its
   * keep-warm trigger accepts the key. Arming spends no load and records no access: it only
   * schedules the renewal that will later reload the value before its deadline.
   *
   * <p>Call this on a resident key to start the renewal cycle, and skip it for a key this instance
   * does not serve. A key that is already armed stays armed; the call returns {@code true} without
   * resetting the renewal deadline. A deployment without a scheduler answers {@code false} instead
   * of throwing.
   *
   * @return {@code true} when a renewal task is armed for the key after the call; {@code false} when
   *         the key is not resident, resolves to no loader, its keep-warm trigger does not accept the
   *         key at this moment, the global warming switch is off, or the task budget is exhausted
   */
  boolean armKeepWarm();

  /**
   * Make the key resident — loading it when absent — and arm its local renewal, as one action.
   *
   * <p><b>Not what the default policy does.</b> {@link HeatPolicy#onHot(HotContext)} keeps the two
   * apart on purpose: a prewarm never arms a renewal, because arming a key nobody reads spends the
   * renewal budget on it, and the read path arms the entry when it is actually read. This
   * combinator is for a policy that has already decided a loaded key must stay warm, not a
   * replacement for the default's split.
   *
   * <p><b>A resident key is armed without a prewarm attempt.</b> Residency is checked first, so a
   * live entry answers {@link WarmOutcome#ALREADY_RESIDENT} and is armed on the spot. Composing the
   * two calls the other way round — always {@code prewarm()} first — is not equivalent: the prewarm
   * gates run <em>before</em> its residency probe, so a key whose policy declares
   * {@code prewarm = OFF} answers {@code TRIGGER_REJECTED} even though it is already resident and
   * its renewal is exactly what the caller wants. "Do not cold-warm, but keep what is hot alive" is
   * a supported declaration ({@code prewarm = OFF, keepWarm = ANY}), and the resident branch must
   * honor it.
   *
   * <p>Arming is skipped only when the key is still absent after the attempt: every outcome that is
   * not {@link WarmOutcome#isResident()} left the table as it was, so there is nothing to renew and
   * the caller does not have to re-derive the framework's gates.
   *
   * <p><b>The outcome describes the key, not the warm switch.</b> A resident key answers
   * {@code ALREADY_RESIDENT} even when {@code zeta.warm.enabled} is false: nothing was loaded
   * because nothing needed loading, and the refused arming is {@link #armKeepWarm()}'s own
   * {@code false}, not a load outcome. A policy that must distinguish "warming is off" calls
   * {@link #prewarm()} itself.
   *
   * <p>The resident branch runs entirely on the calling thread; the load branch arms on whichever
   * thread completed the load, where {@link #armKeepWarm()} is safe.
   *
   * @return a {@link CompletionStage} carrying the warm outcome and whether a renewal is armed afterwards
   */
  default CompletionStage<WarmArmOutcome> prewarmAndArmKeepWarm() {
    if (hasLiveEntry()) {
      return CompletableFuture.completedStage(new WarmArmOutcome(WarmOutcome.ALREADY_RESIDENT, armKeepWarm()));
    }
    return prewarm().thenApply(outcome -> new WarmArmOutcome(outcome, outcome.isResident() && armKeepWarm()));
  }

  /**
   * Combined result of {@link #prewarmAndArmKeepWarm()}: the warm outcome plus whether a renewal
   * cycle is armed for the key afterwards.
   *
   * <p><b>Why two facts.</b> Loading a key and arming its renewal are separate policy decisions: the
   * load can succeed (or find an existing resident) while arming is refused because {@code keepWarm}
   * does not accept the key, {@code zeta.warm.enabled} is false, the renewal budget is full, or no
   * scheduler is wired. Reporting both fields keeps {@code ALREADY_RESIDENT} with an armed renewal
   * distinct from {@code ALREADY_RESIDENT} with nothing armed.
   *
   * @param outcome       the warm attempt's terminal outcome (never {@code null})
   * @param keepWarmArmed whether a renewal task is armed for the key after the call
   */
  record WarmArmOutcome(WarmOutcome outcome, boolean keepWarmArmed) {
    /**
     * Validates that {@code outcome} is non-null.
     *
     * @throws NullPointerException when {@code outcome} is {@code null}
     */
    public WarmArmOutcome {
      Objects.requireNonNull(outcome, "outcome");
    }
  }
}
