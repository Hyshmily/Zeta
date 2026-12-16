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

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.EntryView;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.sync.worker.WorkerDecision;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * The framework-guarded operations a {@link HotKeyHandler} may request for one applied decision,
 * plus the read-only facts that decision settled.
 *
 * <p><b>Lifecycle.</b> One instance belongs to one applied HOT or COOL and is created on the
 * ordered decision dispatcher thread; it is never reused or cached across decisions. A handler may
 * keep the reference, and the facts it exposes stay frozen at that decision, while the entry and
 * heat queries answer for the moment they are called.
 *
 * <p><b>What it cannot do.</b> The context has no write handle: it cannot put, evict or rewrite a
 * TTL, and no operation records an access, so a background load or a renewal never manufactures
 * heat on the node that spent it. Every action re-checks the key's policy itself; a caller cannot
 * bypass a {@code keepWarm = OFF} declaration through this interface. It also exposes no raw
 * {@link CacheLoader} for the same reason it exposes no write: a handler that called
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
 * that performs the cancellation, for {@link #cancelKeepWarmIfCold()}). The loads are asynchronous
 * and return a {@link CompletionStage}; a handler must not block on I/O here. A stage completes on
 * whichever thread finished the load, so a callback chained onto it runs there —
 * {@link #armKeepWarm()} is safe from any thread, which is what makes
 * {@link #prewarmAndArmKeepWarm()} a correct one-liner — and its {@link WarmArmOutcome} reports the
 * arming beside the load, because the two can disagree.
 *
 * <pre>{@code
 * @Bean
 * HotKeyHandler customHandler() {
 *   return new HotKeyHandler() {
 *     @Override
 *     public void onHot(HotKeyContext ctx) {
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
public interface HotKeyContext {
  /**
   * The business key this decision is about, exactly as the caller wrote it: {@code users:42},
   * {@code home_banner}, whatever string the intercepted call produced.
   *
   * <p>There is no envelope to unwrap and no codec to reverse: the key is the caller's own text, so
   * a handler passes it to its repository unchanged and {@link #inPrefix(String)} is the only
   * structural question it can answer.
   *
   * @return the business key
   */
  String key();

  /**
   * The decision that produced this context, as applied: its kind, decision version, epoch and
   * issuing Worker node. The decision version orders Worker broadcasts and is orthogonal to
   * {@link EntryView#dataVersion()}, which the receiving node allocates for the entry itself.
   * Read-only; it carries no payload and no write capability.
   *
   * @return the applied decision
   */
  WorkerDecision decision();

  /**
   * Whether this decision changed the key from cold to hot. {@code false} for a COOL (which grants
   * nothing) and for a repeated HOT over a live lease, so a handler uses it to avoid spending a
   * load on a rebroadcast.
   *
   * @return whether this grant is the key's first
   */
  boolean newlyHot();

  /**
   * Whether this decision arrived in a connect-time {@code HotSnapshot} rather than as a live
   * broadcast. A snapshot is the whole hot set at once, so a handler that prewarms should usually
   * skip it or stagger the work: treating the snapshot as a live burst is what turns a cold start
   * into a source stampede.
   *
   * @return whether the decision came from a snapshot
   */
  boolean fromSnapshot();

  /**
   * The live lease this HOT installed, or {@code null} for a COOL and for a HOT the lease table
   * refused. It carries the owner, epoch and version the grant settled at, and the instant this node
   * observed it.
   *
   * @return the granted lease, or {@code null}
   */
  @Nullable
  HeatLease lease();

  /**
   * The lease this decision actually ended: the previous owner's lease when a HOT took over a dead
   * incarnation, or the revoked lease on a COOL. {@code null} when a COOL only wrote its tombstone,
   * so a handler can tell "a live lease just ended on this node" from "the cluster says cold".
   *
   * @return the ended lease, or {@code null}
   */
  @Nullable
  HeatLease endedLease();

  /**
   * Why {@link #endedLease()} stopped being hot.
   *
   * @return the end reason, or {@code null} when no lease ended
   */
  HeatLease.@Nullable EndReason endReason();

  /**
   * Whether this key sits under {@code prefix}.
   *
   * <p>The only structural test a flat key supports, and the reason it is a prefix rather than an
   * equality: a caller groups keys by writing them that way ({@code users:42} under {@code users:}),
   * so reachability is {@code startsWith} and nothing else. The caller owns the separator — pass
   * {@code users:} when a {@code users_audit} key must not match.
   *
   * @param prefix the key prefix to test, non-null and non-blank
   * @return whether {@link #key()} starts with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  default boolean inPrefix(String prefix) {
    return CacheKeysPolicy.startsWith(prefix, key());
  }

  /**
   * Strips {@code prefix} from {@link #key()} when it matches, or returns {@code null} otherwise.
   *
   * @param prefix the key prefix to strip, non-null and non-blank
   * @return the key suffix after {@code prefix}, or {@code null} when {@link #key()} does not
   *         start with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  default @Nullable String stripPrefix(String prefix) {
    return CacheKeysPolicy.stripPrefix(prefix, key());
  }

  /**
   * A snapshot of the resident entry, or {@code null} when none is resident. A resident past its
   * hard deadline is still returned, with {@link EntryView#hardExpired()} set, so a handler can
   * tell "absent" from "present but unusable"; {@link #hasLiveEntry()} is the servable-only form.
   *
   * <p>The snapshot is advisory: the entry may change before an action applies. {@code value()} is
   * the entry's own reference, not a copy — treat it as read-only.
   *
   * @return the entry snapshot, or {@code null}
   */
  @Nullable
  EntryView entry();

  /**
   * Whether a servable entry is resident: present and not past its hard deadline. This is the
   * precondition for {@link #armKeepWarm()}; a hard-expired entry is not live, even though
   * {@link #entry()} still returns it.
   *
   * @return whether the key has a live resident
   */
  boolean hasLiveEntry();

  /**
   * Whether this instance's local TopK currently holds the key. Cheap: it reads the local sketch
   * and never touches the lease table. Local membership is its own renewal evidence.
   *
   * @return whether the local TopK holds the key
   */
  boolean isLocalHot();

  /**
   * Whether a valid Worker lease currently holds the key. Reads the lease table, so it is more
   * expensive than {@link #isLocalHot()} and can be {@code false} for a genuinely hot key when the
   * deployment has no Worker plane at all — heat is then local-only, and a caller must not read
   * this as "the cluster says cold".
   *
   * @return whether a live cluster lease holds the key
   */
  boolean isClusterHot();

  /**
   * Whether either heat source holds the key. The order is the contract: the local sketch is
   * checked first and short-circuits, so a locally hot key never pays for a lease-table lookup.
   *
   * @return whether the key is locally or cluster hot
   */
  default boolean isHot() {
    return isLocalHot() || isClusterHot();
  }

  /**
   * Whether a local renewal task is currently armed for this key. A state query, not a policy
   * judgment: it never arms, re-arms or probes anything.
   *
   * @return whether a renewal cycle is waiting for this key
   */
  boolean isKeepWarmArmed();

  /**
   * The key's effective policy as a read-only projection: the TTL contract, both triggers and the
   * layer that decided each, whether a loader exists and whether the global switch is on. One
   * resolution, no internal type, and no handle to the loader itself.
   *
   * @return the effective policy projection
   */
  KeyPolicyView policy();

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
   * Load a missing entry through a caller-supplied loader and store it under the key's static TTL.
   * The prewarm trigger is deliberately not consulted: a handler that reaches this method has
   * already decided to spend the load.
   *
   * <p>The loader must be safe to call without the original invocation (no request-scoped state)
   * and must not block the dispatcher thread. It receives the <b>business</b> key, exactly as
   * {@link #key()} reports it; a handler that already holds the argument it built the key from
   * should prefer {@link #prewarm(Supplier)}.
   *
   * <p>Like {@link #prewarm()}, it never arms keep-warm: the store is a prewarm, not a renewal.
   *
   * @param loader the warmable loader; it is invoked with the business key
   * @return a {@link CompletionStage} carrying the terminal outcome
   * @throws NullPointerException when {@code loader} is {@code null}
   */
  CompletionStage<WarmOutcome> prewarm(CacheLoader<String, ?> loader);

  /**
   * Load a missing entry through a caller-supplied supplier and store it under the key's static TTL
   * — the key-free form of {@link #prewarm(CacheLoader)}.
   *
   * <p>A loader is handed the business key and a supplier is not, which is the whole difference: a
   * handler that closed over the argument it already had does not need the key again, and the lambda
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
   * Load a missing entry through a caller-supplied supplier and store it with an explicit hard
   * lifetime, inheriting the global soft-refresh window ({@code zeta.local.soft-ttl-ms}) — the
   * key-free form of {@link #prewarm(CacheLoader, Duration)}.
   *
   * <p>To disable the soft window explicitly, use {@link #prewarm(Supplier, Duration, Duration)}
   * with {@code softTtl = null}.
   *
   * @param loader  the warmable supplier, invoked with no argument
   * @param hardTtl the hard lifetime to store the prewarmed value with, at least 1 millisecond
   * @return a {@link CompletionStage} carrying the terminal outcome
   * @throws NullPointerException     when {@code loader} or {@code hardTtl} is {@code null}
   * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond or above the
   *                                  encodable maximum
   */
  default CompletionStage<WarmOutcome> prewarm(Supplier<?> loader, Duration hardTtl) {
    return prewarm(CacheLoader.supplying(loader), hardTtl);
  }

  /**
   * Load a missing entry through a caller-supplied supplier and store it under explicit durations —
   * the key-free form of {@link #prewarm(CacheLoader, Duration, Duration)}.
   *
   * <p>The form a handler uses when the value's lifetime comes from the call rather than a prefix
   * rule, and the supplier has no argument to read.
   *
   * @param loader  the warmable supplier, invoked with no argument
   * @param hardTtl the hard lifetime to store the prewarmed value with, at least 1 millisecond
   * @param softTtl the soft window, or {@code null} to disable it
   * @return a {@link CompletionStage} carrying the terminal outcome
   * @throws NullPointerException     when {@code loader} or {@code hardTtl} is {@code null}
   * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond or above the
   *                                  encodable maximum, or {@code softTtl} is non-null and
   *                                  below 1 millisecond
   */
  default CompletionStage<WarmOutcome> prewarm(Supplier<?> loader, Duration hardTtl, @Nullable Duration softTtl) {
    return prewarm(CacheLoader.supplying(loader), hardTtl, softTtl);
  }

  /**
   * Load a missing entry through a caller-supplied loader and store it with an explicit hard
   * lifetime, inheriting the global soft-refresh window ({@code zeta.local.soft-ttl-ms}).
   *
   * <p>To disable the soft window explicitly, use {@link #prewarm(CacheLoader, Duration, Duration)}
   * with {@code softTtl = null}.
   *
   * <p>{@code hardTtl} is validated before the load is submitted, so an invalid argument fails
   * without querying the source. Like {@link #prewarm()}, it never arms keep-warm: the store is a
   * prewarm, not a renewal.
   *
   * @param loader  the warmable loader; it is invoked with the business key
   * @param hardTtl the hard lifetime to store the prewarmed value with, at least 1 millisecond
   * @return a {@link CompletionStage} carrying the terminal outcome
   * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond or above the
   *                                  encodable maximum
   * @throws NullPointerException     when {@code loader} or {@code hardTtl} is {@code null}
   */
  CompletionStage<WarmOutcome> prewarm(CacheLoader<String, ?> loader, Duration hardTtl);

  /**
   * Load a missing entry through a caller-supplied loader and store it under explicit durations.
   *
   * <p>The form a handler uses when the value's lifetime comes from the call rather than a prefix
   * rule.
   *
   * <p><b>Durations, not millisecond sentinels.</b> The explicit-lifetime prewarm overloads speak
   * one vocabulary: a {@link Duration} for each window, {@code null} for "no soft window", omitting
   * {@code softTtl} via {@link #prewarm(CacheLoader, Duration)} for "inherit the global soft
   * window", and no duration argument for "inherit the pattern contract" — never a resolved
   * millisecond sentinel, which reads as a declaration in the option records ({@code -1} =
   * disabled) and as a duration elsewhere ({@code 0} = disabled).
   *
   * <p>Both durations are validated before the load is submitted, so an invalid argument fails
   * without querying the source. Like {@link #prewarm()}, it never arms keep-warm: the store is a
   * prewarm, not a renewal.
   *
   * @param loader  the warmable loader; it is invoked with the business key
   * @param hardTtl the hard lifetime to store the prewarmed value with, at least 1 millisecond
   * @param softTtl the soft window, or {@code null} to disable it
   * @return a {@link CompletionStage} carrying the terminal outcome
   * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond or above the
   *                                  encodable maximum, or {@code softTtl} is non-null and below
   *                                  1 millisecond
   * @throws NullPointerException     when {@code loader} or {@code hardTtl} is {@code null}
   */
  CompletionStage<WarmOutcome> prewarm(CacheLoader<String, ?> loader, Duration hardTtl, @Nullable Duration softTtl);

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
  CompletionStage<WarmOutcome> renew(CacheLoader<String, ?> loader);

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
   * does not serve (design decisions: api surface). A key that is already armed stays armed; the
   * call returns {@code true} without resetting the renewal deadline.
   *
   * @return {@code true} when a renewal task is armed for the key after the call; {@code false} when
   *         the key is not resident, resolves to no loader, its keep-warm trigger does not accept the
   *         key at this moment, the global warming switch is off, or the task budget is exhausted
   */
  boolean armKeepWarm();

  /**
   * Make the key resident — loading it when absent — and arm its local renewal, as one action.
   *
   * <p><b>Not what the default handler does.</b> {@link HotKeyHandler#onHot} keeps the two apart on
   * purpose: a prewarm never arms a renewal, because arming a key nobody reads spends the renewal
   * budget on it, and the read path arms the entry when it is actually read. This combinator is for
   * a handler that has already decided a loaded key must stay warm, not a replacement for the
   * default's split.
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
   * {@code ALREADY_RESIDENT} even when {@code zeta.local.warm.enabled} is false: nothing was loaded
   * because nothing needed loading, and the refused arming is {@link #armKeepWarm()}'s own
   * {@code false}, not a load outcome. A handler that must distinguish "warming is off" calls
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
   * Drop this key's scheduled renewal when its keep-warm trigger no longer accepts it. A key that is
   * still locally hot, or still covered by a live cluster lease the trigger accepts, keeps its task.
   *
   * <p>The judgment is the framework's, not the caller's: it resolves the key's policy and re-probes
   * only the heat sources that policy opted into. The cancellation is one-shot — the next read,
   * write or admission that satisfies the trigger arms a fresh task — so this is not a way to
   * disable renewal for a key; that is {@code keepWarm = OFF} or the runtime warm switch.
   */
  void cancelKeepWarmIfCold();

  /**
   * Combined result of {@link #prewarmAndArmKeepWarm()}: the warm outcome plus whether a renewal
   * cycle is armed for the key afterwards.
   *
   * <p><b>Why two facts.</b> Loading a key and arming its renewal are separate policy decisions: the
   * load can succeed (or find an existing resident) while arming is refused because {@code keepWarm}
   * does not accept the key, {@code zeta.local.warm.enabled} is false, the renewal budget is full,
   * or no scheduler is wired. Reporting both fields keeps {@code ALREADY_RESIDENT} with an armed
   * renewal distinct from {@code ALREADY_RESIDENT} with nothing armed.
   *
   * @param outcome       the warm attempt's terminal outcome (never {@code null})
   * @param keepWarmArmed whether a renewal task is armed for the key after the call
   */
  record WarmArmOutcome(WarmOutcome outcome, boolean keepWarmArmed) {
    /** Validates that {@code outcome} is non-null. */
    public WarmArmOutcome {
      Objects.requireNonNull(outcome, "outcome");
    }
  }
}
