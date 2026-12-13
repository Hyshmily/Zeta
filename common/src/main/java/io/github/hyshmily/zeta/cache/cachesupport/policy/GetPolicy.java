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

import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import java.time.Duration;
import java.util.Objects;
import java.util.function.LongSupplier;
import org.jspecify.annotations.Nullable;

/**
 * Immutable per-invocation read options: pure data carrying the resolved
 * storage-side decisions for a single cache <em>read</em> operation.
 *
 * <p>One of three closed option records: each record carries exactly the knobs
 * its call family honors, so passing a read knob to a write is a compile error
 * instead of a silent no-op. The write side is {@link PutPolicy}, the
 * invalidation side {@link InvalidatePolicy}.
 *
 * <p><b>Copy setters are named {@code with*}, never {@code set*}.</b> Every knob is replaced by
 * returning a new instance and leaving the receiver unchanged, so a prebuilt policy stays safe to
 * share across calls and threads. A {@code set}-prefixed name would read as an in-place mutation and
 * invite the caller to discard the returned value, which silently drops the change; {@code with}
 * names the copy, and matches {@code SyncEvent}'s own copy factory.
 *
 * <p>The data source travels <b>outside</b> this record, as an explicit
 * call parameter: either a plain {@link java.util.function.Supplier} reader
 * (everything non-{@code null} is cached) or a
 * {@link CacheLoader} (whose
 * {@code isCacheable} gates L1 storage per key and value). A per-call caller can
 * never smuggle an admission decision through the options — there is no
 * filter component at all.
 *
 * <h2>Lazy TTL contract</h2>
 * The TTL suppliers are evaluated <b>at most once per cache call</b> and only
 * when the value is actually needed — that is, when an entry is created on a
 * cache miss, renewed, or a soft-expire background refresh is scheduled. A
 * plain cache hit never evaluates the suppliers,
 * so SpEL-based TTL expressions cost nothing on the hit path.
 *
 * <h2>Null contract</h2>
 * A {@code null} loader result is never cached: no entry is created, the call
 * returns {@code null}, and the next read re-invokes the loader. There is no
 * opt-out — use {@link CacheLoader#isCacheable}
 * to decline caching a non-{@code null} value while still serving it.
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * // Configured default TTLs, stale-while-revalidate, Worker heat reporting enabled
 * User u = zeta.get("users:42", () -> repo.findById(42L), GetPolicy.defaults());
 *
 * // Explicit hard + soft durations (prebuild and reuse as a constant)
 * private static final GetPolicy USER_POLICY =
 *     GetPolicy.ofTtl(Duration.ofMinutes(5), Duration.ofSeconds(30));
 *
 * // Disable soft refresh (hard expiry only)
 * GetPolicy hardOnly = GetPolicy.ofTtl(Duration.ofMinutes(5), null);
 *
 * // Strict read: never serve stale past soft TTL, keep loader on caller thread (e.g., tx/MDC)
 * GetPolicy strict = GetPolicy.defaults().revalidate().callerRuns();
 *
 * // Maintenance read: serve stale without refreshing and do not report hot-key traffic
 * GetPolicy quiet = GetPolicy.defaults().returnStale().noReport();
 * }</pre>
 *
 * @param hardTtlMs     lazy hard TTL override in milliseconds ({@code 0} = use the
 *                      configured default); evaluated at most once per cache call
 * @param softTtlMs     lazy soft TTL override in milliseconds ({@code 0} = use the configured
 *                      default, {@code -1} = disabled); evaluated at most once per cache call
 * @param stalePolicy   what to do when the cached entry is soft-expired (stale); never
 *                      {@code null} — the canonical constructor and {@link #withStalePolicy}
 *                      reject {@code null}, while {@link #create} defaults {@code null} to
 *                      {@link StalePolicy#SOFT_REFRESH}
 * @param report           whether to allow reporting this access to the Worker for hot-key
 *                         detection
 * @param callerRunsLoader whether the loader must execute on the calling thread while
 *                         SingleFlight still deduplicates same-key loads; {@code false} lets the
 *                         implementation run it on the load executor. Set only where thread
 *                         affinity is part of the caller's contract (annotation reads: the business
 *                         body must keep its transaction, security context and MDC).
 */
public record GetPolicy(
  LongSupplier hardTtlMs,
  LongSupplier softTtlMs,
  StalePolicy stalePolicy,
  boolean report,
  boolean callerRunsLoader
) {
  /** The shared "no override" supplier: a value type, so two policies built alike compare equal. */
  static final LongSupplier ZERO = new FixedTtl(0L);
  /** The shared "disabled soft window" supplier. */
  static final LongSupplier DISABLED_SOFT = new FixedTtl(-1L);
  /** Singleton carrying all-default semantics. */
  private static final GetPolicy DEFAULTS = new GetPolicy(ZERO, ZERO, StalePolicy.SOFT_REFRESH, true, false);

  /**
   * Wraps a static hard TTL override in a constant supplier, sharing the singleton
   * zero supplier for the "no override" case. The chokepoint for every static
   * TTL that reaches this record, so the declaration rule is enforced once:
   * {@code 0} means "configured default", and a hard TTL has no disabled state.
   *
   * @param ttlMs the TTL override in milliseconds ({@code 0} = configured default)
   * @return a supplier returning the override, or the zero supplier for a default
   * @throws IllegalArgumentException when {@code ttlMs} is negative, or exceeds the packed
   *                                  maximum other than {@link Long#MAX_VALUE} — the option
   *                                  boundary rejects what the entry layer could not encode
   */
  static LongSupplier ttlSupplier(long ttlMs) {
    return constantSupplier(ttlMs, false);
  }

  /**
   * Wraps a soft TTL override: {@code -1} is the explicit "disable background refresh" the
   * declaration layer accepts, {@code 0} inherits the configured default, and every positive
   * value is an ordinary duration.
   *
   * @param ttlMs the soft TTL override in milliseconds ({@code -1} = disabled)
   * @return a supplier returning {@code ttlMs}
   * @throws IllegalArgumentException when the value is negative other than {@code -1}, or above
   *                                  the packed maximum other than {@link Long#MAX_VALUE}
   */
  static LongSupplier softTtlSupplier(long ttlMs) {
    return constantSupplier(ttlMs, true);
  }

  static LongSupplier softTtlSupplier(@Nullable Duration softTtl) {
    return softTtl == null ? DISABLED_SOFT : softTtlSupplier(TtlPolicy.requireDurationMs(softTtl, "softTtl"));
  }

  /**
   * The one supplier rule for a declared static TTL: validate the declaration vocabulary once, then
   * share the zero or disabled-soft supplier when applicable. A soft TTL preserves {@code -1}
   * because it is a real instruction ("no window"); a hard TTL has no off state, so {@code -1} is
   * rejected here rather than folded into "inherit".
   *
   * @param ttlMs        the declared TTL in milliseconds
   * @param allowDisable whether {@code -1} is the disable sentinel rather than an invalid value
   * @return the constant supplier, or the shared zero/disabled supplier
   */
  private static LongSupplier constantSupplier(long ttlMs, boolean allowDisable) {
    if (allowDisable) {
      CacheEntry.requireDeclaredSoftTtl(ttlMs, "softTtlMs");
      if (ttlMs == -1L) {
        return DISABLED_SOFT;
      }
    } else {
      CacheEntry.requireDeclaredHardTtl(ttlMs, "hardTtlMs");
    }
    return ttlMs == 0L ? ZERO : new FixedTtl(ttlMs);
  }

  /**
   * Value-typed constant {@link LongSupplier}, so policies declaring the same static TTL satisfy
   * record equality and {@code hashCode} without retaining lambda identity.
   */
  record FixedTtl(long value) implements LongSupplier {
    @Override
    public long getAsLong() {
      return value;
    }
  }

  /**
   * Compact constructor: {@code null} TTL suppliers are normalized to the shared zero supplier so
   * accessors never return {@code null}, and {@code stalePolicy} must be non-{@code null} (design
   * decisions: api surface).
   *
   * @throws NullPointerException when {@code stalePolicy} is {@code null}
   */
  public GetPolicy {
    if (hardTtlMs == null) hardTtlMs = ZERO;
    if (softTtlMs == null) softTtlMs = ZERO;
    Objects.requireNonNull(stalePolicy, "stalePolicy must not be null; use StalePolicy.SOFT_REFRESH");
  }

  /**
   * Builds full options from static TTL values and all explicit
   * cache-control knobs.
   *
   * @param hardTtlMs     hard TTL override ({@code 0} = configured default;
   *                      {@link Long#MAX_VALUE} for permanent entry)
   * @param softTtlMs     soft TTL override ({@code 0} = configured default, {@code -1} = disabled)
   * @param reportEnabled whether to allow reporting this access to the Worker
   * @param stalePolicy   what to do on soft-expire (stale) entries, or {@code null} to take
   *                      {@link StalePolicy#SOFT_REFRESH}
   * @return a new options instance
   */
  public static GetPolicy create(
    long hardTtlMs,
    long softTtlMs,
    boolean reportEnabled,
    @Nullable StalePolicy stalePolicy
  ) {
    return create(hardTtlMs, softTtlMs, reportEnabled, stalePolicy, false);
  }

  /**
   * Builds full options from static TTL values, with an explicit loader-thread requirement.
   *
   * @param hardTtlMs        hard TTL override ({@code 0} = configured default)
   * @param softTtlMs        soft TTL override ({@code 0} = configured default, {@code -1} = disabled)
   * @param reportEnabled    whether to allow reporting this access to the Worker
   * @param stalePolicy      what to do on soft-expire (stale) entries, or {@code null} for
   *                         {@link StalePolicy#SOFT_REFRESH}
   * @param callerRunsLoader whether the loader must execute on the calling thread
   * @return a new options instance
   */
  public static GetPolicy create(
    long hardTtlMs,
    long softTtlMs,
    boolean reportEnabled,
    @Nullable StalePolicy stalePolicy,
    boolean callerRunsLoader
  ) {
    StalePolicy resolved = stalePolicy != null ? stalePolicy : StalePolicy.SOFT_REFRESH;
    if (
      hardTtlMs == 0L && softTtlMs == 0L && reportEnabled && resolved == StalePolicy.SOFT_REFRESH && !callerRunsLoader
    ) {
      return DEFAULTS;
    }
    return new GetPolicy(ttlSupplier(hardTtlMs), softTtlSupplier(softTtlMs), resolved, reportEnabled, callerRunsLoader);
  }

  /**
   * Returns the shared all-defaults options: no TTL override, reporting
   * enabled, and the engine's own stale policy ({@link StalePolicy#SOFT_REFRESH}).
   *
   * @return the default options singleton
   */
  public static GetPolicy defaults() {
    return DEFAULTS;
  }

  /**
   * The defaults with one hard lifetime declared: the form a read that pins a single window needs.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @return a new policy carrying {@code hardTtl} and every other knob at its default
   * @throws IllegalArgumentException when the duration is below 1 millisecond or above the packed
   *                                  maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public static GetPolicy ofTtl(Duration hardTtl) {
    return DEFAULTS.withHardTtl(hardTtl);
  }

  /**
   * The defaults with both lifetimes declared.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @param softTtl the soft window, or {@code null} to disable it
   * @return a new policy carrying both lifetimes and every other knob at its default
   * @throws IllegalArgumentException when a non-null duration is below 1 millisecond or above the
   *                                  packed maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public static GetPolicy ofTtl(Duration hardTtl, @Nullable Duration softTtl) {
    return DEFAULTS.withTtl(hardTtl, softTtl);
  }

  /**
   * A read policy whose entries never hard-expire.
   *
   * <p>The named form of {@code withHardTtl(Long.MAX_VALUE)}: the permanent lifetime is a real
   * engine state (the packed entry field carries a dedicated sentinel), so a caller states it
   * instead of writing the sentinel and hoping it still means what it says.
   *
   * @return a new policy with a permanent hard lifetime and every other knob at its default
   */
  public static GetPolicy permanentHardTtl() {
    return DEFAULTS.withPermanentHardTtl();
  }

  /**
   * Copy setter: a new policy with the hard TTL replaced by a static value; this instance is
   * unchanged.
   *
   * @param hardTtlMs hard TTL override ({@code 0} = configured default;
   *                  {@link Long#MAX_VALUE} for a permanent entry)
   * @return a new policy carrying every other knob unchanged
   * @throws IllegalArgumentException when the value is negative, or above the
   *                                  packed maximum other than {@link Long#MAX_VALUE}
   */
  public GetPolicy withHardTtl(long hardTtlMs) {
    return new GetPolicy(ttlSupplier(hardTtlMs), softTtlMs, stalePolicy, report, callerRunsLoader);
  }

  /**
   * Copy setter for a lazy hard TTL supplier; this instance is unchanged.
   *
   * @param hardTtlMs the lazy override, or {@code null} for no override
   * @return a new policy carrying every other knob unchanged
   */
  @SuppressWarnings("NullAway") // the compact constructor normalizes a null supplier to a zero one
  public GetPolicy withHardTtl(@Nullable LongSupplier hardTtlMs) {
    return new GetPolicy(hardTtlMs, softTtlMs, stalePolicy, report, callerRunsLoader);
  }

  /**
   * Copy setter: a new policy with the soft TTL replaced by a static value; this instance is
   * unchanged.
   *
   * @param softTtlMs soft TTL override ({@code 0} = configured default, {@code -1} = disabled)
   * @return a new policy carrying every other knob unchanged
   * @throws IllegalArgumentException when the value is negative other than {@code -1}, or above the
   *                                  packed maximum other than {@link Long#MAX_VALUE}
   */
  public GetPolicy withSoftTtl(long softTtlMs) {
    return new GetPolicy(hardTtlMs, softTtlSupplier(softTtlMs), stalePolicy, report, callerRunsLoader);
  }

  /**
   * Copy setter for a lazy soft TTL supplier; this instance is unchanged.
   *
   * @param softTtlMs the lazy override, or {@code null} for no override
   * @return a new policy carrying every other knob unchanged
   */
  @SuppressWarnings("NullAway") // the compact constructor normalizes a null supplier to a zero one
  public GetPolicy withSoftTtl(@Nullable LongSupplier softTtlMs) {
    return new GetPolicy(hardTtlMs, softTtlMs, stalePolicy, report, callerRunsLoader);
  }

  /**
   * Copy setter: a new policy with the hard TTL replaced by a duration; this instance is unchanged.
   *
   * <p>The {@link Duration} form carries a duration and nothing else: it has no "inherit" spelling,
   * because a policy that inherits simply does not call this setter. Sub-millisecond durations are
   * rejected rather than truncated — {@code ofNanos(500)} would otherwise become {@code 0ms}, which
   * the declaration vocabulary reads as "inherit the configured default", so a caller asking for a
   * 500µs lifetime would silently get the five-minute one.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @return a new policy carrying every other knob unchanged
   * @throws IllegalArgumentException when the duration is below 1 millisecond, not representable as
   *                                  a {@code long} millisecond count, or above the packed maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public GetPolicy withHardTtl(Duration hardTtl) {
    return withHardTtl(TtlPolicy.requireDurationMs(hardTtl, "hardTtl"));
  }

  /**
   * Copy setter: a new policy with the soft TTL replaced by a duration; this instance is unchanged.
   *
   * <p>To switch the soft window off, use {@link #disableSoftTtl()} — {@code Duration.ZERO} is a
   * duration, not the disable sentinel, and is rejected for the same reason a sub-millisecond one
   * is.
   *
   * @param softTtl the soft window, at least 1 millisecond
   * @return a new policy carrying every other knob unchanged
   * @throws IllegalArgumentException when the duration is below 1 millisecond, not representable as
   *                                  a {@code long} millisecond count, or above the packed maximum
   * @throws NullPointerException     when {@code softTtl} is {@code null}
   */
  public GetPolicy withSoftTtl(Duration softTtl) {
    return withSoftTtl(TtlPolicy.requireDurationMs(softTtl, "softTtl"));
  }

  /**
   * Copy setter: a new policy whose soft window is switched off; this instance is unchanged. The
   * named form of {@code withSoftTtl(-1L)}: a caller never writes the sentinel, while the stored
   * encoding keeps the declaration vocabulary the entry layer reads.
   *
   * @return a new policy carrying a disabled soft window and every other knob unchanged
   */
  public GetPolicy disableSoftTtl() {
    return withSoftTtl(-1L);
  }

  /**
   * Copy setter: a new policy whose hard window never closes; this instance is unchanged. The
   * named form of {@code withHardTtl(Long.MAX_VALUE)}, so the permanent state is not a magic number
   * at the call site.
   *
   * @return a new policy carrying a permanent hard lifetime and every other knob unchanged
   */
  public GetPolicy withPermanentHardTtl() {
    return withHardTtl(Long.MAX_VALUE);
  }

  /**
   * Copy setter for both lifetimes at once: one record built instead of two chained copies, and one
   * place where {@code null} means "no soft window" rather than the {@code -1} sentinel.
   *
   * <p>The soft argument follows {@link #disableSoftTtl()}'s vocabulary: {@code null} disables the
   * window, a real duration declares it. {@code Duration.ZERO} is rejected for the same reason
   * {@link #withSoftTtl(Duration)} rejects it — zero is not the disable spelling here.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @param softTtl the soft window, or {@code null} to disable it
   * @return a new policy carrying both lifetimes and every other knob unchanged
   * @throws IllegalArgumentException when a non-null duration is below 1 millisecond or above the
   *                                  packed maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public GetPolicy withTtl(Duration hardTtl, @Nullable Duration softTtl) {
    return new GetPolicy(
      ttlSupplier(TtlPolicy.requireDurationMs(hardTtl, "hardTtl")),
      softTtlSupplier(softTtl),
      stalePolicy,
      report,
      callerRunsLoader
    );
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
    return new GetPolicy(hardTtlMs, softTtlMs, stalePolicy, report, callerRunsLoader);
  }

  /**
   * Copy setter: a new policy with the reporting flag replaced; this instance is unchanged.
   *
   * @param report whether this read feeds the Worker detection plane
   * @return a new policy carrying every other knob unchanged
   */
  public GetPolicy withReport(boolean report) {
    return new GetPolicy(hardTtlMs, softTtlMs, stalePolicy, report, callerRunsLoader);
  }

  /**
   * Copy setter: a new policy with the loader-thread requirement replaced; this instance is
   * unchanged.
   *
   * @param callerRunsLoader whether the loader must execute on the calling thread
   * @return a new policy carrying every other knob unchanged
   */
  public GetPolicy withCallerRunsLoader(boolean callerRunsLoader) {
    return new GetPolicy(hardTtlMs, softTtlMs, stalePolicy, report, callerRunsLoader);
  }
}
