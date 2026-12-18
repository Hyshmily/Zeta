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
package io.github.hyshmily.zeta.cache.cachesupport.policy;

import java.util.Objects;

/**
 * Immutable per-invocation read options: pure data carrying the storage-side decisions for a single
 * cache <em>read</em> operation.
 *
 * <p>One of four closed option records: each record carries exactly the knobs its call family
 * honors, so passing a read knob to a write is a compile error instead of a silent no-op. The write
 * side is {@link PutPolicy}, the invalidation side {@link InvalidatePolicy}, and the refresh side
 * {@link RefreshPolicy}.
 *
 * <p><b>A read never declares a lifetime.</b> An entry's hard and soft TTL are decided where the
 * entry is created: an explicit {@code put}/{@link io.github.hyshmily.zeta.annotation.ZetaPut}
 * declares them through {@link PutPolicy}, while an implicit fill (a read-through miss, a
 * background refresh of an absent entry, a prewarm or a peer {@code REFRESH}) stores under the
 * key's pattern TTL contract ({@code ZetaWarmConfigurer} / {@code @ZetaCached}'s static
 * {@code hardTtl}/{@code softTtl}) or the global default. A read hit, a soft refresh and a
 * renewal never change a resident entry's declared durations.
 *
 * <p><b>Copy setters are named {@code with*}, never {@code set*}.</b> Every knob is replaced by
 * returning a new instance and leaving the receiver unchanged, so a prebuilt policy stays safe to
 * share across calls and threads. A {@code set}-prefixed name would read as an in-place mutation and
 * invite the caller to discard the returned value, which silently drops the change; {@code with}
 * names the copy, and matches {@code SyncEvent}'s own copy factory.
 *
 * <p>The data source travels <b>outside</b> this record, as an explicit call parameter: either a
 * plain {@link java.util.function.Supplier} reader (everything non-{@code null} is cached) or a
 * {@link io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader} (whose
 * {@code isCacheable} gates L1 storage per key and value). A per-call caller can never smuggle an
 * admission decision through the options — there is no filter component at all.
 *
 * <h2>Null contract</h2>
 * A {@code null} loader result is never cached: no entry is created, the call returns {@code null},
 * and the next read re-invokes the loader. There is no opt-out — use
 * {@link io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader#isCacheable} to decline
 * caching a non-{@code null} value while still serving it.
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * // Configured default behavior, stale-while-revalidate, Worker heat reporting enabled
 * User u = zeta.get("users:42", () -> repo.findById(42L), GetPolicy.defaults());
 *
 * // Strict read: never serve stale, keep loader on caller thread (e.g., tx/MDC)
 * GetPolicy strict = GetPolicy.defaults().revalidate().callerRuns();
 *
 * // Maintenance read: serve stale without refreshing and do not report hot-key traffic
 * GetPolicy quiet = GetPolicy.defaults().returnStale().noReport();
 * }</pre>
 *
 * @param stalePolicy      what to do when the cached entry is soft-expired (stale); never
 *                         {@code null} — the canonical constructor and
 *                         {@link #withStalePolicy} reject {@code null}
 * @param report           whether to allow reporting this access to the Worker for hot-key
 *                         detection
 * @param callerRunsLoader whether the loader must execute on the calling thread while SingleFlight
 *                         still deduplicates same-key loads; {@code false} lets the implementation
 *                         run it on the load executor. Set only where thread affinity is part of the
 *                         caller's contract (annotation reads: the business body must keep its
 *                         transaction, security context and MDC).
 */
public record GetPolicy(StalePolicy stalePolicy, boolean report, boolean callerRunsLoader) {
  private static final GetPolicy[] CACHE = buildCache();

  /** Singleton carrying all-default semantics. */
  private static final GetPolicy DEFAULTS = of(StalePolicy.SOFT_REFRESH, true, false);

  private static GetPolicy[] buildCache() {
    StalePolicy[] policies = StalePolicy.values();
    GetPolicy[] table = new GetPolicy[policies.length << 2];
    for (StalePolicy p : policies) {
      int base = p.ordinal() << 2;
      table[base] = new GetPolicy(p, false, false);
      table[base | 1] = new GetPolicy(p, false, true);
      table[base | 2] = new GetPolicy(p, true, false);
      table[base | 3] = new GetPolicy(p, true, true);
    }
    return table;
  }

  private static GetPolicy of(StalePolicy stalePolicy, boolean report, boolean callerRunsLoader) {
    Objects.requireNonNull(stalePolicy, "stalePolicy must not be null; use StalePolicy.SOFT_REFRESH");
    return CACHE[(stalePolicy.ordinal() << 2) | (report ? 2 : 0) | (callerRunsLoader ? 1 : 0)];
  }

  /**
   * Compact constructor: {@code stalePolicy} must be non-{@code null} (design decisions: api
   * surface).
   *
   * @throws NullPointerException when {@code stalePolicy} is {@code null}
   */
  public GetPolicy {
    Objects.requireNonNull(stalePolicy, "stalePolicy must not be null; use StalePolicy.SOFT_REFRESH");
  }

  /**
   * Returns the shared all-defaults options: reporting enabled, the engine's own stale policy
   * ({@link StalePolicy#SOFT_REFRESH}) and executor-run loads.
   *
   * @return the default options singleton
   */
  public static GetPolicy defaults() {
    return DEFAULTS;
  }

  /**
   * Copy setter: a new policy that revalidates a soft-expired entry on the caller's thread instead
   * of serving it while a background refresh runs; this instance is unchanged.
   *
   * <p>The named form of {@code withStalePolicy(StalePolicy.REVALIDATE)}: a read that must never
   * serve a value past its soft window — a checkout, a balance — states that intent instead of
   * naming an engine enum.
   *
   * @return a new policy carrying {@link StalePolicy#REVALIDATE} and every other knob unchanged
   */
  public GetPolicy revalidate() {
    return withStalePolicy(StalePolicy.REVALIDATE);
  }

  /**
   * Copy setter: a new policy that serves a soft-expired entry and never arms a refresh; this
   * instance is unchanged.
   *
   * <p>The named form of {@code withStalePolicy(StalePolicy.RETURN)}, and the sibling of
   * {@link #revalidate()} and {@link #noReport()}: the three named forms cover every
   * {@link StalePolicy} value a caller reads as an intent, so a call site never spells an engine
   * enum to say "just serve it".
   *
   * @return a new policy carrying {@link StalePolicy#RETURN} and every other knob unchanged
   */
  public GetPolicy returnStale() {
    return withStalePolicy(StalePolicy.RETURN);
  }

  /**
   * Copy setter: a new policy that keeps this read out of the Worker detection plane; this instance
   * is unchanged.
   *
   * <p>The named form of {@code withReport(false)}, for a read that is cache maintenance rather than
   * demand — a warm-up probe, a dashboard preview — and must not manufacture heat.
   *
   * @return a new policy carrying reporting disabled and every other knob unchanged
   */
  public GetPolicy noReport() {
    return withReport(false);
  }

  /**
   * Copy setter: a new policy whose loader stays on the calling thread; this instance is unchanged.
   *
   * <p>The named form of {@code withCallerRunsLoader(true)}, the sibling of {@link #revalidate()}
   * and {@link #noReport()}. A read whose body owns a transaction, a security context or an MDC
   * needs this, and the one-word form keeps a caller from reading the flag name backwards.
   *
   * @return a new policy carrying the caller-runs requirement and every other knob unchanged
   */
  public GetPolicy callerRuns() {
    return withCallerRunsLoader(true);
  }

  /**
   * Copy setter: a new policy with the stale policy replaced; this instance is unchanged.
   *
   * @param stalePolicy what to do on a soft-expired entry (never {@code null})
   * @return a new policy carrying every other knob unchanged
   * @throws NullPointerException when {@code stalePolicy} is {@code null}
   */
  public GetPolicy withStalePolicy(StalePolicy stalePolicy) {
    return of(stalePolicy, report, callerRunsLoader);
  }

  /**
   * Copy setter: a new policy with the reporting flag replaced; this instance is unchanged.
   *
   * @param report whether this read feeds the Worker detection plane
   * @return a new policy carrying every other knob unchanged
   */
  public GetPolicy withReport(boolean report) {
    return of(stalePolicy, report, callerRunsLoader);
  }

  /**
   * Copy setter: a new policy with the loader-thread requirement replaced; this instance is
   * unchanged.
   *
   * @param callerRunsLoader whether the loader must execute on the calling thread
   * @return a new policy carrying every other knob unchanged
   */
  public GetPolicy withCallerRunsLoader(boolean callerRunsLoader) {
    return of(stalePolicy, report, callerRunsLoader);
  }
}
