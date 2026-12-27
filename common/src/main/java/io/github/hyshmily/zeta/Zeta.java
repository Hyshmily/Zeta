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
package io.github.hyshmily.zeta;

import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.heat.TopKey;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Public facade of the Zeta library — the sole API entry point for app-mode deployments.
 *
 * <p>Four data verbs (<b>get / put / invalidate / refresh</b>), each paired with one policy type
 * ({@link GetPolicy}, {@link PutPolicy}, {@link InvalidatePolicy}, {@link RefreshPolicy}), their
 * batch forms ({@code getAll}, {@code putAll}, {@code invalidateAll},
 * {@code invalidatePrefix}, {@code clearAll}, {@code refreshAll}), the cache-aside request reads
 * {@link #getIfPresent} / {@link #getAllPresent}, the stats-quiet
 * {@code peek*} probes and the sub-plane views ({@link #warm()}, {@link #detector()},
 * {@link #stats()}, {@link #unsafe()}).
 *
 * <ul>
 *   <li><b>Data plane</b> (this interface): reads return the generic value directly —
 *       {@code null} = miss ("no value this time"); a loader's {@code null} result is
 *       <b>never cached</b> (no entry is written, the next read re-invokes the loader). A
 *       {@code null} options argument selects the same policy as the verb's no-options overload.
 *       Batch reads ({@link #getAll(Collection, BatchCacheLoader, GetPolicy)}) load misses and
 *       refresh soft-expired entries in one source call per circuit-breaker shard, omitting keys
 *       with no value (missing key = miss). The cache-aside request read
 *       ({@link #getIfPresent(String)}) serves fresh L1 values and counts hits and
 *       misses without loading or refreshing. A refresh renews a value without touching the
 *       entry's lifecycle policy; a TTL change is a {@code put}.</li>
 *   <li><b>Key addressing</b>: a key is the business {@code String} the caller wrote — there is no
 *       envelope and nothing to encode. An annotated method's {@code key} expression produces that
 *       same string, so {@code zeta.invalidate("users:42")} addresses exactly the entry a
 *       {@code @ZetaCached(key = "'users:' + #id")} read wrote, and every observer — a
 *       {@link CacheLoader}, a {@code SyncEvent}, a heat lease, a Worker decision — receives the
 *       same text. A key scheme that sweeps or groups by prefix must therefore separate its
 *       segments itself ({@code "users:"}, not {@code "users"}).</li>
 *   <li><b>Entry escape hatch</b>: {@link #unsafe()} exposes read-only {@link EntryView} snapshots,
 *       manual maintenance ({@code cleanUp()}), and {@code forgetDedup(...)}.</li>
 *   <li><b>Sub-planes</b> ({@link #warm()}, {@link #detector()}, {@link #stats()},
 *       {@link #unsafe()}): proactive async warming/renewal and warming policy inspection,
 *       local/cluster heat queries, L1 statistics, and the raw Caffeine escape hatch behind
 *       zero-allocation views (Caffeine's {@code Cache.policy()} pattern).</li>
 * </ul>
 *
 * <p>
 * <b>Sync semantics:</b> {@code sync} knobs ({@link PutPolicy#defaults()},
 * {@link RefreshPolicy#synced()}, {@link InvalidatePolicy#localOnly()}) control <b>cross-instance
 * synchronization</b> — a fire-and-forget fan-out tolerated by TTL convergence,
 * never a blocking wait for peer acknowledgement. Writes default to cluster sync on
 * ({@link PutPolicy#isSync()}); invalidation defaults to {@link InvalidatePolicy.Scope#BOTH};
 * refresh defaults to local-only.
 *
 * <p>
 * <b>Argument validation:</b> blank or null keys, null required callbacks or collections,
 * and negative TTLs or top-K limits are rejected before any cache work — {@link IllegalArgumentException}
 * for a null or blank key, a non-positive tag count, a negative TTL, a negative top-K limit or
 * another invalid value; {@link NullPointerException} for a null required callback, value or
 * collection argument. Write and invalidate batches ({@code putAll}, {@code invalidateAll},
 * {@code tagAll}) are all-or-nothing on invalid keys: one bad row rejects the whole call before
 * any cache work.
 *
 * <p>
 * <b>Entry lifetime.</b> A read accepts no TTL: an entry's hard and soft lifetimes are decided
 * when it is created — an explicit {@code put}/{@code @ZetaPut} declares them through
 * {@link PutPolicy}; an implicit fill (a read-through miss, a refresh of an absent key, a prewarm
 * or a peer REFRESH) stores under the key's pattern {@link io.github.hyshmily.zeta.policy.Ttl}
 * contract (or the global default). Reads, refreshes and renewals never rewrite a resident
 * entry's declared durations, and heat never alters entry TTLs.
 *
 * <p>
 * <b>Thread safety:</b> all methods are thread-safe. A read is linearized at its own
 * lookup and is not re-evaluated against later mutations: a {@code get} whose loader is
 * already running may return the value it loaded even though a concurrent {@code put},
 * {@code refresh} or invalidation has since landed. The newer mutation owns the L1 entry;
 * the in-flight caller is neither cancelled nor made to wait for the mutation.
 *
 * <p>
 * The default implementation is {@link DefaultZeta} (wired by
 * {@code ZetaAutoConfiguration}); the engine behind it is
 * {@code HotKeyCache} over one Caffeine L1 table.
 *
 * <h2>Quick start</h2>
 * <pre>{@code
 * // Read-through (single key and batch — one source call per circuit-breaker shard)
 * User user = zeta.get("users:42", () -> repo.findById(42L));
 * Map<String, User> users = zeta.getAll(keys, repo::findAllByKeys);
 *
 * // Cache-aside request read: serves fresh L1 only, counts hits and misses, never loads
 * User cached = zeta.getIfPresent("users:42");
 *
 * // Cache write and invalidation
 * zeta.put("users:42", updated, PutPolicy.hardTtl(Duration.ofMinutes(5)));
 * zeta.invalidate("users:42");
 * zeta.invalidatePrefix("users:");
 *
 * // Value-only refresh and proactive async warming
 * zeta.refreshAll(keys, repo::findAllByKeys, RefreshPolicy.synced());
 * zeta.warm().prewarmAll(keys);
 * }</pre>
 */
public interface Zeta {
  /**
   * How much of the access-recording pipeline a tag call performs: the call site states its
   * intent instead of passing positional flags.
   */
  enum TagMode {
    /** Shared counter: local add and Worker report (default). */
    RECORD,
    /** Direct local add only; skip the Worker report. */
    DETECT_ONLY,
    /** Direct Worker report only; skip the local add. */
    REPORT_ONLY,
  }

  /** Tag a cache key once on the full pipeline ({@link TagMode#RECORD}). */
  default void tag(String cacheKey) {
    detector().tag(cacheKey, 1L, TagMode.RECORD);
  }

  /** Tag a cache key {@code count} times on the full pipeline ({@link TagMode#RECORD}). */
  default void tag(String cacheKey, long count) {
    detector().tag(cacheKey, count, TagMode.RECORD);
  }

  /** Batched weighted tagging on the full pipeline ({@link TagMode#RECORD}). */
  default void tagAll(Map<String, Long> keyCounts) {
    detector().tagAll(keyCounts, TagMode.RECORD);
  }

  /** Batched tagging on the full pipeline ({@link TagMode#RECORD}), one tag per key. */
  default void tagAll(Collection<String> cacheKeys) {
    detector().tagAll(cacheKeys, TagMode.RECORD);
  }

  /**
   * Inspect the resident L1 value without loading, refreshing, counting a request or feeding
   * hot-key detection — the diagnostic counterpart of {@link #get}.
   *
   * <p>A soft-expired entry is served as-is: no refresh is armed and no request is counted. A
   * hard-expired entry is evicted and answers {@code null}, as does an absent key. A request path
   * uses {@link #get} (read-through) or {@link #getIfPresent} (cache-only).
   *
   * @param cacheKey the key to look up
   * @param <V>      the value type
   * @return the resident value, or {@code null} when none is servable
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  <V> @Nullable V peek(String cacheKey);

  /**
   * Type-safe counterpart of {@link #peek(String)}: returns the resident L1 value cast to
   * {@code type}, or {@code null} when absent or hard-expired. Throws {@link ClassCastException} on
   * type mismatch.
   *
   * @throws ClassCastException when the resident value is not assignable to {@code type}
   *
   * @param cacheKey the key to look up
   * @param type     the expected value class (never {@code null})
   * @param <V>      the value type
   * @return the resident value cast to {@code type}, or {@code null}
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   * @throws NullPointerException     when {@code type} is {@code null}
   */
  <V> @Nullable V peek(String cacheKey, Class<V> type);

  /**
   * Inspect the resident entry without loading, refreshing, counting a request or feeding detection —
   * the diagnostic counterpart of {@link #peek(String)}.
   *
   * <p>The same quiet probe, answered as a snapshot: the value, the {@code dataVersion} the entry was
   * stamped with, both remaining lifetimes and the two expiry judgments as of this call. It exists so
   * a dashboard or an audit can read an entry without inspecting raw internal cache wrappers and
   * re-deriving the arithmetic against the monotonic clock itself.
   *
   * <p>The snapshot is advisory: the entry may change before the caller looks at it. A resident past
   * its hard deadline is evicted and answers {@code null}, exactly as {@link #peek(String)} does.
   *
   * <pre>{@code
   * EntryView view = zeta.peekEntry("users:42");
   * if (EntryView.isLive(view) && view.isFresh()) {
   *   User user = view.valueAs(User.class);
   * }
   * }</pre>
   *
   * @param cacheKey the key to inspect
   * @return the entry snapshot, or {@code null} when none is servable
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  @Nullable
  EntryView peekEntry(String cacheKey);

  /**
   * Batch form of {@link #peek(String)}: quietly inspects each distinct valid key against one
   * monotonic clock sample without loading, refreshing, counting requests or feeding hot-key
   * detection.
   *
   * <p>Validation is all-or-nothing (any null or blank element throws
   * {@link IllegalArgumentException}); duplicates collapse in first-seen order. Hard-expired
   * entries are evicted and omitted from the result map; soft-expired entries are returned as-is
   * without triggering a refresh.
   *
   * <pre>{@code
   * Map<String, User> cached = zeta.peekAll(List.of("users:1", "users:2"));
   * }</pre>
   *
   * @param cacheKeys the keys to inspect (all-or-nothing validation; duplicates collapse)
   * @param <V>       the value type
   * @return an insertion-ordered map of key → resident value; absent or hard-expired keys are omitted
   * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
   * @throws NullPointerException     when {@code cacheKeys} is {@code null}
   */
  <V> Map<String, V> peekAll(Collection<String> cacheKeys);

  /**
   * Type-safe batch counterpart of {@link #peekAll(Collection)}: quietly inspects each distinct
   * valid key against one monotonic clock sample, omitting absent and hard-expired entries and
   * throwing {@link ClassCastException} when any resident value is not assignable to {@code type}.
   *
   * @param cacheKeys the keys to inspect (all-or-nothing validation; duplicates collapse)
   * @param type      the expected value class (never {@code null})
   * @param <V>       the value type
   * @return an insertion-ordered map of key → resident value matching {@code type}
   * @throws ClassCastException       when a resident value is not assignable to {@code type}
   * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
   * @throws NullPointerException     when {@code cacheKeys} or {@code type} is {@code null}
   */
  <V> Map<String, V> peekAll(Collection<String> cacheKeys, Class<V> type);

  /**
   * Batch form of {@link #peekEntry(String)}: quietly snapshots each distinct valid key against one
   * monotonic clock sample without loading, refreshing, counting requests or feeding detection.
   *
   * <p>Validation is all-or-nothing (any null or blank element throws
   * {@link IllegalArgumentException}); duplicates collapse in first-seen order. Hard-expired
   * entries are evicted and omitted from the result map; soft-expired entries are returned with
   * {@link EntryView#isStale()} set.
   *
   * <pre>{@code
   * Map<String, EntryView> views = zeta.peekAllEntries(keys);
   * views.forEach((k, view) -> log.debug("{} fresh={} remainingHard={}", k, view.isFresh(), view.remainingHard()));
   * }</pre>
   *
   * @param cacheKeys the keys to inspect (all-or-nothing validation; duplicates collapse)
   * @return an insertion-ordered map of key → {@link EntryView}; absent or hard-expired keys are omitted
   * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
   * @throws NullPointerException     when {@code cacheKeys} is {@code null}
   */
  Map<String, EntryView> peekAllEntries(Collection<String> cacheKeys);

  /**
   * Request-path cache-aside read: serves a fresh resident L1 value and counts it as a hit (feeding
   * local detection and Worker reporting), or counts one miss and returns {@code null}.
   */
  <V> @Nullable V getIfPresent(String cacheKey);

  /**
   * Type-safe cache-aside request read: throws {@link ClassCastException} when a fresh resident
   * holds a value not assignable to {@code type}.
   */
  <V> @Nullable V getIfPresent(String cacheKey, Class<V> type);

  /**
   * Batch cache-aside request read: all-or-nothing key validation, one monotonic clock sample,
   * returns an insertion-ordered map of fresh resident values.
   */
  <V> Map<String, V> getAllPresent(Collection<String> cacheKeys);

  /**
   * Type-safe batch cache-aside request read: throws {@link ClassCastException} when any fresh
   * resident holds a value not assignable to {@code type}.
   */
  <V> Map<String, V> getAllPresent(Collection<String> cacheKeys, Class<V> type);

  /**
   * One-off get with a typed loader: the loader (including its
   * {@link CacheLoader#isCacheable admission} decision) travels with the
   * call; options carry only read-behavior knobs (stale policy, reporting, caller-runs). The
   * admission filter is derived from the loader's {@code isCacheable}, so a caller cannot
   * override it through the read options; {@code GetPolicy} carries no filter at all.
   *
   * <p><b>Read-through only.</b> There is no {@code get(key)} overload without a source: this verb
   * always loads on a miss so the answer can be produced under SingleFlight, the pre-read version
   * stamp and the loader's admission. A request-path cache-aside read whose source the caller owns
   * is {@link #getIfPresent(String)} (fresh-only, counted, no load); {@link #peek(String)}
   * is the stats-quiet diagnostic probe and must not serve a request path (a hot key read only through
   * it would cool while still hot).
   *
   * <p>The engine calls {@link CacheLoader#reload} (not {@link CacheLoader#load})
   * for its background refresh.
   *
   * <p><b>Loader thread contract.</b> With {@link GetPolicy#callerRunsLoader()}
   * set, a load this call performs runs on the calling thread and the read
   * returns only after that invocation completes. A same-key follower that joins
   * another call's in-flight load performs no load of its own. A loader that
   * owns caller-bound state — a one-shot invocation chain, a transaction, a
   * security context — therefore requires caller-runs and must not expect its
   * {@code load} to be replayed.
   *
   * <p><b>No TTL on a read.</b> A value loaded on a miss is stored under the key's pattern TTL
   * contract (declared through {@code @ZetaCached}, a {@code ZetaKeyPolicyConfigurer} registration
   * or {@code KeyPolicyRegistry}), or the global defaults when no pattern declares one. To declare a
   * lifetime for a value your application wrote, use {@link #put(String, Object, PutPolicy)}.
   *
   * <pre>{@code
   * CacheLoader<User> loader = CacheLoader.admitting(
   *     key -> repo.findByKey(key),
   *     (key, user) -> !user.isDraft()
   * );
   * User user = zeta.get("users:42", loader, GetPolicy.defaults());
   * }</pre>
   *
   * @param cacheKey the key to retrieve
   * @param loader   the value loader for cache misses / refreshes
   * @param options  the per-invocation read options ({@code null} =
   *                 {@link GetPolicy#defaults()})
   * @param <V>      the value type
   * @return the cached or loaded value; {@code null} = miss
   * @throws NullPointerException     when {@code loader} is {@code null}
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  <V> @Nullable V get(String cacheKey, CacheLoader<V> loader, @Nullable GetPolicy options);

  /**
   * One-off get with a plain reader — the convenience form of
   * {@link #get(String, CacheLoader, GetPolicy)} for a value source that does not need the key.
   *
   * <p>It has the same semantics as
   * {@code get(cacheKey, CacheLoader.supplying(reader), options)}:
   * {@code isCacheable} is always {@code true} (everything non-{@code null} is cached), and a
   * background soft refresh re-invokes the same reader. The engine adapts the supplier lazily on a
   * miss or soft refresh, so a plain hit allocates neither an adapter nor a read context. To
   * serve-but-not-store specific values, pass a full {@link CacheLoader} with
   * {@code isCacheable}; to supply a value using the key, use
   * {@link #get(String, CacheLoader, GetPolicy)} (or {@link CacheLoader#supplying} when the closure
   * already holds the key).
   *
   * <pre>{@code
   * User user = zeta.get("users:42", () -> repo.findById(42L), GetPolicy.defaults());
   * }</pre>
   *
   * @param cacheKey the key to retrieve
   * @param reader   the zero-argument value supplier for cache misses and background refreshes
   * @param options  the per-invocation read options ({@code null} =
   *                 {@link GetPolicy#defaults()})
   * @param <V>      the value type
   * @return the cached or loaded value; {@code null} = miss
   * @throws NullPointerException     when {@code reader} is {@code null}
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  <V> @Nullable V get(String cacheKey, Supplier<V> reader, @Nullable GetPolicy options);

  /**
   * Read-through get backed by the key's registered pattern loader: the loader the key's pattern
   * declared through {@code @ZetaCached}, {@code ZetaKeyPolicyConfigurer} or
   * {@code KeyPolicyRegistry}; a key no pattern covers falls back to the registry's fallback loader.
   * The form for a caller that owns no loader of its own — an admin endpoint, a scheduled task, a
   * message handler — and only knows the key and the expected type.
   *
   * <p>A fresh L1 hit is served and counted like a {@link #get} hit without consulting the pattern.
   * When the read must load, a key whose pattern declares no loader is a wiring error rather than a
   * silent miss: {@link IllegalStateException} is thrown before the load. A value not assignable to
   * {@code type} fails with {@link ClassCastException}.
   *
   * @param cacheKey the key to retrieve
   * @param type     the expected value class (never {@code null})
   * @param options  the per-invocation read options ({@code null} =
   *                 {@link GetPolicy#defaults()})
   * @param <V>      the value type
   * @return the cached or loaded value cast to {@code type}; {@code null} = miss
   * @throws IllegalStateException    when the read must load and the key's pattern declares no loader
   * @throws ClassCastException       when the resolved value is not assignable to {@code type}
   * @throws NullPointerException     when {@code type} is {@code null}
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  <V> @Nullable V get(String cacheKey, Class<V> type, @Nullable GetPolicy options);

  /**
   * Read-through get with a typed {@link CacheLoader} and default read options.
   *
   * @param cacheKey the key to retrieve
   * @param loader   the value loader
   * @param <V>      the value type
   * @return the cached or loaded value; {@code null} = miss
   * @throws NullPointerException     when {@code loader} is {@code null}
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  default <V> @Nullable V get(String cacheKey, CacheLoader<V> loader) {
    return get(cacheKey, loader, GetPolicy.defaults());
  }

  /**
   * Read-through get with a plain reader and default read options.
   *
   * @param cacheKey the key to retrieve
   * @param reader   the value supplier for cache misses
   * @param <V>      the value type
   * @return the cached or loaded value; {@code null} = miss
   * @throws NullPointerException     when {@code reader} is {@code null}
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  default <V> @Nullable V get(String cacheKey, Supplier<V> reader) {
    return get(cacheKey, reader, GetPolicy.defaults());
  }

  /**
   * Read-through get backed by the key's registered pattern loader and default read options.
   *
   * @param cacheKey the key to retrieve
   * @param type     the expected value class (never {@code null})
   * @param <V>      the value type
   * @return the cached or loaded value cast to {@code type}; {@code null} = miss
   * @throws IllegalStateException    when the read must load and the key's pattern declares no loader
   * @throws ClassCastException       when the resolved value is not assignable to {@code type}
   * @throws NullPointerException     when {@code type} is {@code null}
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  default <V> @Nullable V get(String cacheKey, Class<V> type) {
    return get(cacheKey, type, GetPolicy.defaults());
  }

  /**
   * Batch get through a {@link BatchCacheLoader}: misses are resolved by <b>one source call per
   * circuit-breaker shard</b> ({@link BatchCacheLoader#loadBatch}), soft-expired hits under
   * {@link io.github.hyshmily.zeta.policy.StalePolicy#SOFT_REFRESH} are refreshed in the background
   * by one call per shard ({@link BatchCacheLoader#reloadBatch}), and L1 storage admission is
   * consulted per key ({@link BatchCacheLoader#isCacheable}).
   *
   * <p>Because {@link BatchCacheLoader} is a {@link FunctionalInterface}, plain lambdas and method
   * references ({@code zeta.getAll(keys, repo::findAllByIds)}) work directly with default
   * admit-all semantics; use {@link BatchCacheLoader#admitting} or
   * {@link BatchCacheLoader#reloading} when custom admission or a separate reload seam is needed.
   *
   * <p>All keys share one read context. Misses are stored under each key's pattern TTL contract
   * (or the global default). Key validation is all-or-nothing: any null or blank element throws
   * {@link IllegalArgumentException}. A key
   * omitted from (or mapped to {@code null} in) the returned map is an empty read (neither stored
   * nor returned); unrequested keys in the returned map are ignored, and a {@code null} map is
   * treated as empty.
   *
   * <p><b>One call per shard.</b> Keys are grouped by the pattern owning their circuit breaker
   * (their failure domain). Each miss still elects its own SingleFlight entry so concurrent
   * {@link #get} and {@code getAll} calls coalesce in both directions. Writes into L1 apply per key
   * through the version and invalidation guards.
   *
   * <p><b>Failure scope.</b> Within one shard, misses share one source outcome (exception, timeout
   * or breaker denial) across that shard's keys and any concurrent callers that joined them. Across
   * shards, and for keys joined from another flight, failures remain isolated — healthy shards are
   * still stored and returned. The first failure is rethrown with remaining distinct failures
   * attached as suppressed (deduplicated by identity and by suppression status). A key holding a
   * hard-valid stale entry degrades to it individually.
   *
   * <p><b>Threading.</b> With {@link GetPolicy#callerRunsLoader()} each shard runs sequentially on
   * the calling thread (preserving transaction, security context and MDC); inside an active
   * read-write transaction the batch runs isolated — neither shared with followers nor stored in
   * L1. A shard carrying an {@link Error} stops dispatching further shards after settling itself.
   * Without caller-runs every shard is submitted before any is joined.
   *
   * <p><b>No self-re-entry.</b> Calling {@code get} or {@code getAll} for a key already being
   * loaded by the current thread is rejected with {@link IllegalStateException}.
   *
   * <pre>{@code
   * // Plain lambda / method reference: misses and soft refreshes batch by circuit-breaker shard
   * Map<String, User> users = zeta.getAll(
   *     List.of("users:1", "users:2", "users:3"),
   *     repo::findAllByKeys
   * );
   *
   * // Custom per-key admission and separate stateless reload seam
   * BatchCacheLoader<User> loader = BatchCacheLoader.reloading(
   *     keys -> repo.findAllInTx(keys),
   *     repo::findAllReadOnly,
   *     (key, user) -> !user.isDraft()
   * );
   * Map<String, User> admitted = zeta.getAll(keys, loader, GetPolicy.defaults().callerRuns());
   * }</pre>
   *
   * @param cacheKeys the keys to retrieve (all-or-nothing validation; duplicates collapse in
   *                  first-seen order)
   * @param loader    the batch loader for misses, admission and background refreshes
   * @param options   the shared per-invocation read options ({@code null} =
   *                  {@link GetPolicy#defaults()})
   * @param <V>       the value type
   * @return a map of key → loaded or cached value; keys with no value are omitted
   * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
   * @throws NullPointerException     when {@code cacheKeys} or {@code loader} is {@code null}
   * @throws RuntimeException         the first failure; remaining keys and healthy shards are still
   *                                  processed and distinct secondary failures attached as suppressed
   */
  <V> Map<String, V> getAll(Collection<String> cacheKeys, BatchCacheLoader<V> loader, @Nullable GetPolicy options);

  /**
   * Batch get with the default read options — see
   * {@link #getAll(Collection, BatchCacheLoader, GetPolicy)}.
   *
   * @param cacheKeys the keys to retrieve (all-or-nothing validation; duplicates collapse)
   * @param loader    the batch loader for misses, admission and background refreshes
   * @param <V>       the value type
   * @return a map of key → loaded or cached value; keys with no value are omitted
   * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
   * @throws NullPointerException     when {@code cacheKeys} or {@code loader} is {@code null}
   */
  default <V> Map<String, V> getAll(Collection<String> cacheKeys, BatchCacheLoader<V> loader) {
    return getAll(cacheKeys, loader, GetPolicy.defaults());
  }

  /**
   * Batch read-through backed by each key's registered pattern loader — the batch form of
   * {@link #get(String, Class, GetPolicy)} for a caller that only knows the keys and the expected
   * type.
   *
   * <p><b>All-or-nothing validation.</b> Every key is validated and resolved <em>before</em> any
   * key is loaded; any null or blank element throws {@link IllegalArgumentException}, and a key
   * whose pattern declares no loader (neither a {@link BatchCacheLoader} nor a single
   * {@link CacheLoader}) rejects the whole call with {@link IllegalStateException}, so a wiring gap
   * is never half-served. Duplicates collapse in first-seen order.
   *
   * <p><b>Grouping.</b> Keys whose pattern shares the same {@link BatchCacheLoader} instance
   * (grouped by identity) are loaded together through one batch call per shard; keys backed by a
   * single {@link CacheLoader} are loaded one by one. Failures stay isolated per group and per key:
   * healthy keys are still returned, and the first failure is rethrown with distinct secondary
   * failures attached as suppressed. The returned map is insertion-ordered by the input key order
   * and omits keys with no value. A value not assignable to {@code type} fails with
   * {@link ClassCastException}.
   *
   * @param cacheKeys the keys to retrieve (all-or-nothing validation; duplicates collapse)
   * @param type      the expected value class (never {@code null})
   * @param options   the shared per-invocation read options ({@code null} =
   *                  {@link GetPolicy#defaults()})
   * @param <V>       the value type
   * @return an insertion-ordered map of key → loaded or cached value; keys with no value are omitted
   * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
   * @throws IllegalStateException    when any key's pattern declares no loader
   * @throws ClassCastException       when a resolved value is not assignable to {@code type}
   * @throws NullPointerException     when {@code cacheKeys} or {@code type} is {@code null}
   */
  <V> Map<String, V> getAll(Collection<String> cacheKeys, Class<V> type, @Nullable GetPolicy options);

  /**
   * Batch read-through backed by pattern loaders and default read options — see
   * {@link #getAll(Collection, Class, GetPolicy)}.
   *
   * @param cacheKeys the keys to retrieve (all-or-nothing validation; duplicates collapse)
   * @param type      the expected value class (never {@code null})
   * @param <V>       the value type
   * @return an insertion-ordered map of key → loaded or cached value; keys with no value are omitted
   * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
   * @throws IllegalStateException    when any key's pattern declares no loader
   * @throws ClassCastException       when a resolved value is not assignable to {@code type}
   * @throws NullPointerException     when {@code cacheKeys} or {@code type} is {@code null}
   */
  default <V> Map<String, V> getAll(Collection<String> cacheKeys, Class<V> type) {
    return getAll(cacheKeys, type, GetPolicy.defaults());
  }

  /**
   * Pure cache write. There is no business writer and no load: "mutate the
   * source, then update the cache" orchestration belongs to the caller.
   * The default is cluster-synced and transaction-deferred ({@link PutPolicy#defaults()}):
   * the writer bumps a {@code dataVersion}, applies the value locally, and tells peers to
   * <b>drop</b> the key at that version. The value never travels — a peer removes its copy and
   * reloads the key through its own loader on the next read. In standalone mode
   * ({@code zeta.sync.enabled=false}) sync is a no-op; {@link PutPolicy#localOnly()} skips the
   * broadcast. Transaction-aware: inside a Spring transaction the write waits for commit (rollback
   * drops it) unless {@link PutPolicy#immediate()} bypasses the deferral.
   *
   * <p>
   * {@code put(key, null)} throws {@link NullPointerException} — null is
   * never cached. A put re-declares the lifetime; the entry's existing
   * durations are replaced by this call's TTLs, and heat has no vote. Any inheriting ({@code 0})
   * TTL side resolves against the key's pattern {@link io.github.hyshmily.zeta.policy.Ttl}
   * contract, then the global default. Values are stored as-is (no value codec).
   *
   * <pre>{@code
   * // Cluster-synced write with configured defaults (peers drop their copy)
   * zeta.put("users:42", user);
   *
   * // Cluster-synced write with explicit hard and soft TTLs
   * zeta.put("users:42", user, PutPolicy.of(Ttl.of(Duration.ofMinutes(5), Duration.ofSeconds(30))));
   *
   * // Local-only write (single-instance deployment)
   * zeta.put("users:42", user, PutPolicy.localOnly());
   * }</pre>
   *
   * @param cacheKey the key to write
   * @param value    the value to cache (never {@code null})
   * @param options  the write options ({@code null} = {@link PutPolicy#defaults()})
   * @throws NullPointerException     when {@code value} is {@code null} (null is never cached)
   * @throws IllegalArgumentException when {@code cacheKey} is null/blank or a TTL is negative
   */
  void put(String cacheKey, Object value, @Nullable PutPolicy options);

  /**
   * Pure cache write with default options (no TTL override, cluster sync on, transaction-deferred).
   * Equivalent to {@code put(cacheKey, value, PutPolicy.defaults())}.
   *
   * @param cacheKey the key to write
   * @param value    the value to cache (never {@code null})
   * @throws NullPointerException     when {@code value} is {@code null}
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  default void put(String cacheKey, Object value) {
    put(cacheKey, value, PutPolicy.defaults());
  }

  /**
   * Batch form of {@link #put(String, Object, PutPolicy)}: one policy for the
   * whole map, one transaction boundary, and one contiguous version block per
   * chunk of {@link io.github.hyshmily.zeta.util.clock.StampClock#MAX_ATOMIC_RANGE}
   * keys.
   *
   * <p><b>Validation is all-or-nothing.</b> The map, every key and every value
   * are checked before any cache work; a null/blank key or null value rejects
   * the whole call, so a caller error never writes a prefix of the batch. An
   * empty map is a no-op after the shared options are normalized.
   *
   * <p><b>Not atomic.</b> A failure after some keys were applied leaves those
   * keys written. The guarantee is version ordering, not all-or-nothing: a
   * concurrent single write is ordered against the whole chunk (older than every
   * chunk stamp or newer than every one), never interleaved. Use a surrounding
   * transaction when all-or-nothing is required.
   *
   * <p>{@code sync} announces the applied entries to peers as value-less
   * {@code INVALIDATE_BATCH} frames, one per stamp chunk (up to
   * {@link io.github.hyshmily.zeta.sync.local.SyncEntry#MAX_BATCH_ENTRIES}
   * keys per frame); peers drop those keys and reload them on demand. No value
   * ever crosses the wire. The entries are copied into an insertion-ordered
   * snapshot while they are validated, so a concurrent mutation of the caller's
   * map is not observed and cannot inject an unchecked row into the write.
   * Inheriting ({@code 0}) TTL sides resolve per key against the key's pattern
   * {@link io.github.hyshmily.zeta.policy.Ttl} contract, then the global default.
   *
   * @param entries the keys and values to write; every key must be non-blank and
   *                every value non-null
   * @param options the shared write options ({@code null} =
   *                {@link PutPolicy#defaults()})
   * @throws IllegalArgumentException when a key is null/blank or a TTL is
   *                                  negative
   * @throws NullPointerException     when the map or a value is null
   */
  void putAll(Map<String, ?> entries, @Nullable PutPolicy options);

  /**
   * Batch cache write with default options ({@link PutPolicy#defaults()}).
   * Equivalent to {@code putAll(entries, PutPolicy.defaults())}.
   *
   * @param entries the keys and values to write; every key must be non-blank and every value non-null
   * @throws NullPointerException     when the map or a value is null
   * @throws IllegalArgumentException when a key is null or blank
   */
  default void putAll(Map<String, ?> entries) {
    putAll(entries, PutPolicy.defaults());
  }

  /**
   * Invalidate a single key from L1. The default policy removes locally and notifies peers
   * ({@link InvalidatePolicy.Scope#BOTH}) and defers to {@code afterCommit} inside active
   * transactions; {@link InvalidatePolicy#localOnly()} leaves cluster convergence to hard-TTL
   * expiry and is only correct for single-instance deployments.
   *
   * <p><b>Peer convergence is best-effort and bounded by TTL, not by latency.</b>
   * Outside an active transaction this node's entry is removed synchronously; inside one,
   * the default {@code immediate=false} defers the removal to {@code afterCommit} (pass
   * {@link InvalidatePolicy#immediate()} or {@link InvalidatePolicy#withImmediate(boolean)} to
   * bypass the deferral). The deferral also covers {@link InvalidatePolicy.Scope#REMOTE}: a
   * rollback sends no peer invalidation at all. Peers are told through a fire-and-forget broadcast
   * with no publisher confirms. A peer that misses the message stays stale until the entry's
   * remaining hard TTL expires (default 5min; heat never alters entry TTLs). A read already in
   * flight when the removal runs may still return the value it loaded, but that value is not
   * stored.
   *
   * <pre>{@code
   * // Default: evict locally and broadcast to peers (deferred to afterCommit in a transaction)
   * zeta.invalidate("users:42");
   *
   * // Bypass transaction deferral and evict immediately
   * zeta.invalidate("users:42", InvalidatePolicy.immediate());
   *
   * // Local-only eviction (single-instance deployment)
   * zeta.invalidate("users:42", InvalidatePolicy.localOnly());
   * }</pre>
   *
   * @param cacheKey the key to invalidate
   * @param options  the invalidation options ({@code null} =
   *                 {@link InvalidatePolicy#defaults()})
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  void invalidate(String cacheKey, @Nullable InvalidatePolicy options);

  /**
   * Invalidate one key with the default options (cluster sync on, transaction-deferred).
   *
   * @param cacheKey the key to invalidate
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  default void invalidate(String cacheKey) {
    invalidate(cacheKey, InvalidatePolicy.defaults());
  }

  /**
   * Invalidate a collection of keys from L1 — see
   * {@link #invalidate(String, InvalidatePolicy)}.
   *
   * <p><b>Validation is all-or-nothing.</b> The collection and every element are checked before
   * any cache work; a null/blank element rejects the whole call, so a batch built from a query
   * result must drop its no-key rows first. Duplicate keys collapse in first-seen order and an
   * empty collection is a no-op.
   *
   * @param cacheKeys the keys to invalidate; every element must be non-blank
   * @param options   the invalidation options ({@code null} =
   *                  {@link InvalidatePolicy#defaults()})
   * @throws IllegalArgumentException when any element is null or blank
   * @throws NullPointerException     when {@code cacheKeys} is {@code null}
   */
  void invalidateAll(Collection<String> cacheKeys, @Nullable InvalidatePolicy options);

  /**
   * Invalidate a collection of keys with the default options (cluster sync on).
   *
   * @param cacheKeys the keys to invalidate; every element must be non-blank
   * @throws IllegalArgumentException when any element is null or blank
   * @throws NullPointerException     when {@code cacheKeys} is {@code null}
   */
  default void invalidateAll(Collection<String> cacheKeys) {
    invalidateAll(cacheKeys, InvalidatePolicy.defaults());
  }

  /**
   * Clear every local entry whose business key starts with {@code prefix}, and
   * optionally broadcast one {@code INVALIDATE_PREFIX} to peers.
   *
   * <p>This is the scoped counterpart of {@link #clearAll(InvalidatePolicy)}:
   * it sweeps one key family without evicting unrelated families. The prefix is matched against
   * the key exactly as the caller wrote it — programmatic keys and annotation keys alike — so a
   * scheme must end its segments with a separator. {@code "user"} also collects {@code users:1} and
   * {@code user_auth:1}; {@code "users:"} collects only the users family.
   *
   * <p>{@link InvalidatePolicy.Scope#LOCAL} sweeps locally without broadcasting;
   * {@link InvalidatePolicy.Scope#BOTH} sweeps locally and broadcasts;
   * {@link InvalidatePolicy.Scope#REMOTE} broadcasts without touching local
   * entries. Either scope defers to {@code afterCommit} inside an active
   * transaction unless the policy's {@code immediate} flag is set. A local sweep
   * is version-guarded: an entry written after the clear stamp survives, exactly
   * as a peer's post-clear write does. The sweep is best-effort termination, not
   * a linearizable barrier; the recorded prefix watermark refuses later fills
   * that started before the clear, and a local sweep drops the prefix's in-flight
   * loads so a read that starts after it cannot join one (a
   * {@link InvalidatePolicy.Scope#REMOTE} clear applies the same kill on the
   * receiving peer).
   *
   * <p><b>Prefixes overlap.</b> A watermark recorded for {@code users:} also covers
   * {@code users:vip:}, which is what makes one clear of a wide family safe while a narrower
   * family keeps its own entries; the reverse is not true, so clearing {@code users:vip:} leaves
   * the rest of {@code users:} untouched.
   *
   * <pre>{@code
   * // Sweep all keys under "users:" locally and across peers
   * zeta.invalidatePrefix("users:");
   *
   * // Sweep locally and immediately without broadcasting
   * zeta.invalidatePrefix("users:", InvalidatePolicy.localOnly().withImmediate(true));
   * }</pre>
   *
   * @param prefix  the business key prefix; must not be null or blank
   * @param options the invalidation options ({@code null} = {@link InvalidatePolicy#defaults()})
   * @throws IllegalArgumentException when {@code prefix} is null or blank
   */
  void invalidatePrefix(String prefix, @Nullable InvalidatePolicy options);

  /**
   * Clear every local entry under {@code prefix}, including peers, with the
   * default invalidation options — see {@link #invalidatePrefix(String, InvalidatePolicy)}.
   *
   * @param prefix the business key prefix; must not be null or blank
   * @throws IllegalArgumentException when {@code prefix} is null or blank
   */
  default void invalidatePrefix(String prefix) {
    invalidatePrefix(prefix, InvalidatePolicy.defaults());
  }

  /**
   * Clear the whole L1 cache across the cluster: remove every local entry and
   * send exactly one {@code INVALIDATE_ALL} message, independent of how many
   * keys this instance holds.
   *
   * <p>This is the table-wide flush. It is deliberately <b>not</b> a prefix clear:
   * the annotation verbs keep every operation scoped to the keys they address, and
   * {@link #invalidatePrefix(String, InvalidatePolicy)} sweeps one key family without touching the
   * others. Use this method only when every key must go.
   *
   * <p>Scope selects the blast radius: {@link InvalidatePolicy.Scope#LOCAL}
   * sweeps this JVM only and never broadcasts;
   * {@link InvalidatePolicy.Scope#REMOTE} broadcasts without sweeping. Either
   * scope defers to {@code afterCommit} inside an active transaction unless the
   * policy's {@code immediate} flag is set.
   *
   * <p>A local sweep keeps a write allocated after the clear stamp, exactly as peers keep
   * it; the local sweep and the peer guard share the same version rule. A local sweep also
   * drops the matching in-flight loads, so a read that starts after it cannot join a load
   * that began before it; a {@link InvalidatePolicy.Scope#REMOTE} clear applies the same
   * kill on each receiving peer.
   *
   * @param options the clear options ({@code null} = {@link InvalidatePolicy#defaults()})
   */
  void clearAll(@Nullable InvalidatePolicy options);

  /**
   * Clear the whole L1 cache across the cluster with the default invalidation
   * options — see {@link #clearAll(InvalidatePolicy)}.
   */
  default void clearAll() {
    clearAll(InvalidatePolicy.defaults());
  }

  /**
   * Reload the given key from a zero-argument value source and apply it under the value-only
   * contract of {@link #refresh(String, CacheLoader, RefreshPolicy)}.
   *
   * <p>It is the supplier-shaped form of {@link #refresh(String, CacheLoader, RefreshPolicy)}:
   * {@code isCacheable} is always {@code true} (every non-{@code null} result is stored) and the
   * background refresh seam is the same supplier. Pass a {@link CacheLoader} when the refresh needs
   * a per-key admission rule or a background distinct from the foreground load.
   *
   * <p><b>Value-only renewal.</b> A resident entry keeps its declared hard and soft TTL durations
   * (heat never alters entry TTLs). Only an absent or hard-expired key is rebuilt under its
   * pattern's declared {@link io.github.hyshmily.zeta.policy.Ttl} contract (falling back to the
   * global default TTLs when none is declared). Changing a TTL is a {@code put} (or invalidate +
   * get), never a refresh.
   *
   * @param cacheKey the key to refresh
   * @param reader   the zero-argument value supplier, run on the caller thread (or the after-commit
   *                 thread inside a transaction unless {@link RefreshPolicy#immediate()} is set)
   * @param policy   the refresh options ({@code null} = {@link RefreshPolicy#defaults()})
   * @throws IllegalArgumentException when the key is null or blank
   * @throws NullPointerException     when the reader is null
   */
  void refresh(String cacheKey, Supplier<?> reader, @Nullable RefreshPolicy policy);

  /**
   * Reload the given key through {@link CacheLoader#reload} and apply it under
   * the value-only contract below. The loader's
   * {@link CacheLoader#isCacheable admission} is honored: a declined value
   * (like a {@code null} reload) skips the apply and leaves the resident entry
   * untouched.
   *
   * <p><b>Value-only renewal.</b> A resident entry keeps its declared hard and soft TTL durations
   * (heat never alters entry TTLs). Only an absent or hard-expired key is rebuilt under its
   * pattern's declared {@link io.github.hyshmily.zeta.policy.Ttl} contract (falling back to the
   * global default TTLs when none is declared). Changing a TTL is a {@code put} (or invalidate +
   * get), never a refresh.
   *
   * <p><b>Ordering note:</b> the version is allocated before the load, so a concurrent synced
   * {@code put} landing during the load holds the newer version and this refresh's stale apply is
   * skipped instead of regressing it; the skipped value is not broadcast either. A {@code null}
   * loader result <b>skips the refresh</b>: the current entry stays — a refresh that learned nothing
   * must not evict the value it was asked to renew.
   *
   * <p>{@code reload}, not {@code load}, is the refresh seam: a refresh can run
   * on an after-commit or caller-owned scheduler thread where the original
   * call's transaction, security context and MDC are gone. Pass a
   * {@link Supplier} (or {@link CacheLoader#supplying}) when the load needs the caller's context.
   *
   * <pre>{@code
   * CacheLoader<User> loader = CacheLoader.reloading(
   *     key -> repo.findInTx(key),
   *     repo::findReadOnly
   * );
   * zeta.refresh("users:42", loader, RefreshPolicy.synced());          // reloads via reload(), broadcasts REFRESH
   * zeta.refresh("users:42", loader, RefreshPolicy.syncedImmediate()); // bypasses tx afterCommit deferral
   * }</pre>
   *
   * @param cacheKey the key to refresh
   * @param loader   the loader whose {@code reload} produces the value
   * @param policy   the refresh options ({@code null} = {@link RefreshPolicy#defaults()})
   * @throws IllegalArgumentException when the key is null or blank
   * @throws NullPointerException     when the loader is null
   */
  void refresh(String cacheKey, CacheLoader<?> loader, @Nullable RefreshPolicy policy);

  /**
   * Reload the given key through its pattern's registered background loader and apply it under the
   * value-only contract of {@link #refresh(String, CacheLoader, RefreshPolicy)}.
   *
   * <p>The form for a caller that owns no loader of its own — an admin endpoint, a scheduled task, a
   * message handler — and only knows the key. The loader is the one the key's pattern declared in a
   * {@code ZetaKeyPolicyConfigurer} registration (or through {@code @ZetaCached} /
   * {@code KeyPolicyRegistry}); a key no pattern covers falls back to the registry's fallback
   * loader, and a pattern that declared none is a wiring error rather than a silent no-op. The
   * pattern's {@link CacheLoader#isCacheable admission} still applies, so a declined value leaves
   * the resident entry untouched.
   *
   * @param cacheKey the key to refresh
   * @param policy   the refresh options ({@code null} = {@link RefreshPolicy#defaults()})
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   * @throws IllegalStateException    when the key's pattern declares no background loader
   */
  void refresh(String cacheKey, @Nullable RefreshPolicy policy);

  /**
   * Refresh a key locally through a supplier.
   * Equivalent to {@code refresh(cacheKey, reader, RefreshPolicy.defaults())}.
   *
   * @param cacheKey the key to refresh
   * @param reader   the value supplier
   * @throws IllegalArgumentException when the key is null or blank
   * @throws NullPointerException     when the reader is null
   */
  default void refresh(String cacheKey, Supplier<?> reader) {
    refresh(cacheKey, reader, RefreshPolicy.defaults());
  }

  /**
   * Refresh a key locally through {@link CacheLoader#reload}.
   * Equivalent to {@code refresh(cacheKey, loader, RefreshPolicy.defaults())}.
   *
   * @param cacheKey the key to refresh
   * @param loader   the loader whose {@code reload} produces the value
   * @throws IllegalArgumentException when the key is null or blank
   * @throws NullPointerException     when the loader is null
   */
  default void refresh(String cacheKey, CacheLoader<?> loader) {
    refresh(cacheKey, loader, RefreshPolicy.defaults());
  }

  /**
   * Refresh the given key locally through its pattern's registered background loader.
   * Equivalent to {@code refresh(cacheKey, RefreshPolicy.defaults())}.
   *
   * @param cacheKey the key to refresh
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   * @throws IllegalStateException    when the key's pattern declares no background loader
   */
  default void refresh(String cacheKey) {
    refresh(cacheKey, RefreshPolicy.defaults());
  }

  /**
   * Batch variant of {@link #refresh(String, Supplier, RefreshPolicy)}: refreshes
   * heterogeneous keys whose sources are per-key closures, all under one shared policy.
   *
   * <p>Per-key isolation: one failing loader does not abort the batch — a failed
   * key is collected and the fan-out keeps submitting while the executor
   * accepts. The first failure is rethrown after the fan-out settles, with the
   * rest attached as suppressed (an {@link Error}, if any, is promoted as the primary failure).
   * A submission failure stops further submission but still waits for every task already accepted
   * before rethrowing.
   *
   * <p>Argument validation (blank key, null loader) runs before any task is
   * submitted, so a caller error never enters the fan-out. The validated entries
   * are snapshotted before submission: a concurrent map mutation cannot inject
   * an unvalidated key or loader between validation and dispatch. An empty map
   * is a no-op after the options are normalized.
   *
   * <p>The fan-out runs on the injected refresh executor, whose admission
   * policy owns back-pressure; a rejected submission stops the fan-out and is
   * reported after every accepted task settles. A single-entry batch runs
   * inline on the calling thread. Inside an active transaction the whole batch
   * defers to {@code afterCommit} unless {@link RefreshPolicy#immediate()} is set.
   *
   * @param loaders a map of key → value supplier
   * @param policy  the shared refresh options ({@code null} = {@link RefreshPolicy#defaults()})
   * @throws IllegalArgumentException when a key is null or blank
   * @throws NullPointerException     when the map or a loader is null
   */
  void refreshAll(Map<String, ? extends Supplier<?>> loaders, @Nullable RefreshPolicy policy);

  /**
   * Batch refresh of heterogeneous keys with default local-only policy.
   * Equivalent to {@code refreshAll(loaders, RefreshPolicy.defaults())}.
   *
   * @param loaders a map of key → value supplier
   * @throws IllegalArgumentException when a key is null or blank
   * @throws NullPointerException     when the map or a loader is null
   */
  default void refreshAll(Map<String, ? extends Supplier<?>> loaders) {
    refreshAll(loaders, RefreshPolicy.defaults());
  }

  /**
   * Batch refresh through one {@link BatchCacheLoader}: reloads all distinct valid keys in a single
   * {@link BatchCacheLoader#reloadBatch} call under one transaction boundary and one pre-read
   * version stamp, avoiding N+1 source queries.
   *
   * <p>Matches {@link #getAll(Collection, BatchCacheLoader, GetPolicy)} so batch reads and batch
   * refreshes share one functional SPI. Keys omitted from (or mapped to {@code null} in) the
   * returned map, or declined by {@link BatchCacheLoader#isCacheable}, leave their resident entries
   * untouched. Key validation is all-or-nothing (any null or blank element throws
   * {@link IllegalArgumentException}), and duplicates collapse in first-seen order.
   *
   * <pre>{@code
   * // Reload a batch in one query and broadcast REFRESH hints to peers
   * zeta.refreshAll(List.of("users:1", "users:2"), repo::findAllByKeys, RefreshPolicy.synced());
   * }</pre>
   *
   * @param cacheKeys the keys to refresh (all-or-nothing validation; duplicates collapse)
   * @param loader    the batch loader whose {@code reloadBatch} produces refreshed values
   * @param policy    the shared refresh options ({@code null} = {@link RefreshPolicy#defaults()})
   * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
   * @throws NullPointerException     when {@code cacheKeys} or {@code loader} is {@code null}
   */
  void refreshAll(Collection<String> cacheKeys, BatchCacheLoader<?> loader, @Nullable RefreshPolicy policy);

  /**
   * Batch refresh through one {@link BatchCacheLoader}, local-only.
   * Equivalent to {@code refreshAll(cacheKeys, loader, RefreshPolicy.defaults())}.
   *
   * @param cacheKeys the keys to refresh (all-or-nothing validation; duplicates collapse)
   * @param loader    the batch loader whose {@code reloadBatch} produces refreshed values
   * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
   * @throws NullPointerException     when {@code cacheKeys} or {@code loader} is {@code null}
   */
  default void refreshAll(Collection<String> cacheKeys, BatchCacheLoader<?> loader) {
    refreshAll(cacheKeys, loader, RefreshPolicy.defaults());
  }

  /**
   * Batch refresh through each key's own pattern-registered loader — the batch form of
   * {@link #refresh(String, RefreshPolicy)}.
   *
   * <p>The shape a message handler or a binlog replay actually has: a list of keys and nothing else,
   * with the loader already bound by a {@code ZetaKeyPolicyConfigurer} pattern registration (or
   * {@code @ZetaCached} / {@code KeyPolicyRegistry}). Building one closure per key just to fit
   * {@link #refreshAll(Map, RefreshPolicy)} is the work this overload removes, and looping
   * {@code refresh(key)} serially loses the fan-out.
   *
   * <p><b>All-or-nothing validation.</b> Every key is validated and its pattern loader
   * resolved <em>before</em> any task is submitted; any null or blank element throws
   * {@link IllegalArgumentException}, and a key whose pattern declares no loader rejects
   * the whole call with {@link IllegalStateException}. A half-submitted batch would leave the caller
   * unable to tell which keys were refreshed.
   *
   * <p><b>Grouping.</b> Keys whose pattern shares the same {@link BatchCacheLoader} instance
   * (grouped by identity) are refreshed together through one {@code reloadBatch} call per group;
   * keys backed by a single {@link CacheLoader} are refreshed one by one. Isolation and failure
   * semantics are the other {@code refreshAll} forms': one failing key does not abort the batch, the
   * first failure is rethrown with the rest attached as suppressed, and the batch runs on the
   * refresh executor (a single key runs inline).
   *
   * @param cacheKeys the keys to refresh (all-or-nothing validation; duplicates collapse)
   * @param policy    the shared refresh options ({@code null} = {@link RefreshPolicy#defaults()})
   * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
   * @throws IllegalStateException    when any key's pattern declares no background loader
   * @throws NullPointerException     when {@code cacheKeys} is {@code null}
   */
  void refreshAll(Collection<String> cacheKeys, @Nullable RefreshPolicy policy);

  /**
   * Batch refresh through each key's pattern loader, local-only.
   * Equivalent to {@code refreshAll(cacheKeys, RefreshPolicy.defaults())}.
   *
   * @param cacheKeys the keys to refresh (all-or-nothing validation; duplicates collapse)
   * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
   * @throws IllegalStateException    when any key's pattern declares no background loader
   * @throws NullPointerException     when {@code cacheKeys} is {@code null}
   */
  default void refreshAll(Collection<String> cacheKeys) {
    refreshAll(cacheKeys, RefreshPolicy.defaults());
  }

  /**
   * Non-blocking read and refresh plane returning {@link CompletionStage}s.
   *
   * <p>Fresh L1 hits complete immediately without a thread switch, soft-expired hits under
   * {@link io.github.hyshmily.zeta.policy.StalePolicy#SOFT_REFRESH} complete immediately with the
   * stale value while triggering an asynchronous background refresh, and misses coalesce with both
   * synchronous and asynchronous callers through SingleFlight.
   *
   * @return the asynchronous data-plane view
   */
  Async async();

  /** Non-blocking {@link CompletionStage}-based read and refresh view. */
  interface Async {
    /**
     * Non-blocking read-through for a single key.
     *
     * @param cacheKey    the key to retrieve
     * @param asyncLoader supplier producing the miss/refresh stage
     * @param options     per-invocation read options ({@code null} = {@link GetPolicy#defaults()})
     * @param <V>         the value type
     * @return a stage completing with the cached/loaded value, or {@code null} on a miss
     */
    <V> CompletionStage<@Nullable V> get(
      String cacheKey,
      Supplier<? extends CompletionStage<@Nullable V>> asyncLoader,
      @Nullable GetPolicy options
    );

    /** Non-blocking read-through for a single key with default read options. */
    default <V> CompletionStage<@Nullable V> get(
      String cacheKey,
      Supplier<? extends CompletionStage<@Nullable V>> asyncLoader
    ) {
      return get(cacheKey, asyncLoader, GetPolicy.defaults());
    }

    /**
     * Non-blocking batch read-through issuing one loader invocation per circuit-breaker shard for
     * foreground misses.
     *
     * @param cacheKeys   keys to retrieve (all-or-nothing validation; duplicates collapse)
     * @param batchLoader function returning a stage with loaded values for requested shard keys
     * @param options     shared per-invocation read options ({@code null} = {@link GetPolicy#defaults()})
     * @param <V>         the value type
     * @return a stage completing with key → value entries; absent keys are omitted
     */
    <V> CompletionStage<Map<String, V>> getAll(
      Collection<String> cacheKeys,
      Function<Set<String>, ? extends CompletionStage<? extends @Nullable Map<String, V>>> batchLoader,
      @Nullable GetPolicy options
    );

    /** Non-blocking batch read-through with default read options. */
    default <V> CompletionStage<Map<String, V>> getAll(
      Collection<String> cacheKeys,
      Function<Set<String>, ? extends CompletionStage<? extends @Nullable Map<String, V>>> batchLoader
    ) {
      return getAll(cacheKeys, batchLoader, GetPolicy.defaults());
    }

    /**
     * Non-blocking value-only refresh preserving a resident entry's declared lifetimes.
     *
     * @param cacheKey    the key to refresh
     * @param asyncLoader supplier producing the refreshed value stage
     * @param policy      refresh options ({@code null} = {@link RefreshPolicy#defaults()})
     * @param <V>         the value type
     * @return a stage completing with the loaded value (or {@code null} when skipped)
     */
    <V> CompletionStage<@Nullable V> refresh(
      String cacheKey,
      Supplier<? extends CompletionStage<@Nullable V>> asyncLoader,
      @Nullable RefreshPolicy policy
    );

    /** Non-blocking value-only refresh with default local-only policy. */
    default <V> CompletionStage<@Nullable V> refresh(
      String cacheKey,
      Supplier<? extends CompletionStage<@Nullable V>> asyncLoader
    ) {
      return refresh(cacheKey, asyncLoader, RefreshPolicy.defaults());
    }
  }

  /**
   * Proactive async warming and renewal plane: non-blocking cold prewarming, async resident
   * renewal, keep-warm state queries, and read-only pattern policy inspection.
   *
   * <p>Every action on this view is asynchronous, local-only, respects
   * {@code zeta.warm.enabled} and the shared background budget, records no access, and reports
   * refusals or failures as {@link WarmOutcome} values rather than throwing — separating it cleanly
   * from synchronous {@link #refresh}. Registration remains startup-only through
   * {@link io.github.hyshmily.zeta.policy.KeyPolicyRegistry} /
   * {@link io.github.hyshmily.zeta.policy.ZetaKeyPolicyConfigurer}.
   *
   * <pre>{@code
   * // Prewarm cold keys in batch (one reloadBatch call and one permit per circuit-breaker shard)
   * Map<String, WarmOutcome> outcomes = zeta.warm()
   *     .prewarmAll(productKeys, repo::findAllByKeys)
   *     .toCompletableFuture()
   *     .join();
   *
   * // Renew a single live resident asynchronously under its registered pattern loader
   * zeta.warm().renew("users:42").thenAccept(outcome -> log.debug("renew -> {}", outcome));
   * }</pre>
   *
   * @return the warming plane view
   */
  Warm warm();

  /** Proactive async warming, renewal, and warming-policy view. */
  interface Warm {
    /**
     * Load a cold key through its pattern's registered loader and store it under the pattern's
     * declared lifetime, without blocking the caller.
     *
     * <p>The pattern's prewarm trigger is not consulted because the caller explicitly named the
     * key; the global warm switch ({@code zeta.warm.enabled}), loader presence, and residency
     * still gate the request, returning {@link WarmOutcome#DISABLED}, {@link WarmOutcome#NO_LOADER},
     * or {@link WarmOutcome#ALREADY_RESIDENT} immediately without touching the source.
     *
     * @param cacheKey the business key to warm
     * @return a stage completing with the terminal outcome; a refusal completes immediately
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     */
    CompletionStage<WarmOutcome> prewarm(String cacheKey);

    /**
     * Load a cold key through a caller-supplied loader and store it under the key's resolved
     * pattern lifetime, without blocking the caller.
     *
     * @param cacheKey the business key to warm
     * @param loader   the background loader; receives the business key
     * @return a stage completing with the terminal outcome
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     * @throws NullPointerException     when {@code loader} is {@code null}
     */
    CompletionStage<WarmOutcome> prewarm(String cacheKey, CacheLoader<?> loader);

    /**
     * Key-free form of {@link #prewarm(String, CacheLoader)} for a caller that already captured the
     * lookup argument in a closure. Equivalent to
     * {@code prewarm(cacheKey, CacheLoader.supplying(loader))}: the supplier is invoked with no
     * argument and every non-{@code null} result is admitted.
     *
     * @param cacheKey the business key to warm
     * @param loader   the background value supplier
     * @return a stage completing with the terminal outcome
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     * @throws NullPointerException     when {@code loader} is {@code null}
     */
    default CompletionStage<WarmOutcome> prewarm(String cacheKey, Supplier<?> loader) {
      return prewarm(cacheKey, CacheLoader.supplying(loader));
    }

    /**
     * Batch form of {@link #prewarm(String)} for startup warm-up or pre-promotion warming through
     * each key's registered pattern loader. Key validation is all-or-nothing (any null or blank
     * element throws {@link IllegalArgumentException}); duplicates collapse in input order. Keys
     * whose pattern shares the same {@link BatchCacheLoader}
     * instance (grouped by identity) are warmed together in one batch call; the rest run through
     * the single-key path. A closed warm switch answers {@link WarmOutcome#DISABLED} for every key.
     *
     * @param cacheKeys the business keys to warm (all-or-nothing validation; duplicates collapse)
     * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
     * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
     * @throws NullPointerException     when {@code cacheKeys} is {@code null}
     */
    CompletionStage<Map<String, WarmOutcome>> prewarmAll(Collection<String> cacheKeys);

    /**
     * Batch cold prewarm through one {@link BatchCacheLoader}: loads cold keys in <b>one
     * {@link BatchCacheLoader#reloadBatch} call and one background permit per circuit-breaker
     * shard</b>, storing each admitted value under its key's resolved pattern lifetime without
     * blocking the caller or arming keep-warm.
     *
     * <p>Keys already holding a live L1 entry immediately answer {@link WarmOutcome#ALREADY_RESIDENT}
     * without spending a permit or querying the source. Concurrent foreground {@link Zeta#get} and
     * {@link Zeta#getAll} calls coalesce with the in-flight prewarm through SingleFlight. Key
     * validation is all-or-nothing (any null or blank element throws
     * {@link IllegalArgumentException}); duplicates collapse in first-seen order.
     *
     * <pre>{@code
     * zeta.warm().prewarmAll(flashSaleKeys, productRepo::findAllByKeys);
     * }</pre>
     *
     * @param cacheKeys the business keys to warm (all-or-nothing validation; duplicates collapse)
     * @param loader    the batch background loader
     * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
     * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
     * @throws NullPointerException     when {@code cacheKeys} or {@code loader} is {@code null}
     */
    CompletionStage<Map<String, WarmOutcome>> prewarmAll(Collection<String> cacheKeys, BatchCacheLoader<?> loader);

    /**
     * Asynchronously reload a live resident entry through its pattern's registered loader and
     * re-arm both of its declared lifetimes, deduplicated against any in-flight soft refresh or
     * keep-warm renewal. Absent or hard-expired keys complete immediately with
     * {@link WarmOutcome#ABSENT_OR_EXPIRED} without touching the data source.
     *
     * @param cacheKey the business key to renew
     * @return a stage completing with the terminal outcome
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     */
    CompletionStage<WarmOutcome> renew(String cacheKey);

    /**
     * Asynchronously reload a live resident entry through a caller-supplied loader and re-arm both
     * of its declared lifetimes.
     *
     * @param cacheKey the business key to renew
     * @param loader   the background loader; receives the business key
     * @return a stage completing with the terminal outcome
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     * @throws NullPointerException     when {@code loader} is {@code null}
     */
    CompletionStage<WarmOutcome> renew(String cacheKey, CacheLoader<?> loader);

    /**
     * Key-free form of {@link #renew(String, CacheLoader)}. Equivalent to
     * {@code renew(cacheKey, CacheLoader.supplying(loader))}.
     *
     * @param cacheKey the business key to renew
     * @param loader   the background value supplier
     * @return a stage completing with the terminal outcome
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     * @throws NullPointerException     when {@code loader} is {@code null}
     */
    default CompletionStage<WarmOutcome> renew(String cacheKey, Supplier<?> loader) {
      return renew(cacheKey, CacheLoader.supplying(loader));
    }

    /**
     * Batch form of {@link #renew(String)}: asynchronously renews only resident keys through their
     * registered pattern loaders, answering {@link WarmOutcome#ABSENT_OR_EXPIRED} immediately for
     * absent keys without loading them. Key validation is all-or-nothing (any null or blank element
     * throws {@link IllegalArgumentException}), duplicates collapse in
     * first-seen order, and keys sharing one {@link BatchCacheLoader} instance are renewed in one
     * batch call.
     *
     * @param cacheKeys the business keys to renew (all-or-nothing validation; duplicates collapse)
     * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
     * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
     * @throws NullPointerException     when {@code cacheKeys} is {@code null}
     */
    CompletionStage<Map<String, WarmOutcome>> renewAll(Collection<String> cacheKeys);

    /**
     * Batch renewal through one {@link BatchCacheLoader}: renews every resident key among
     * {@code cacheKeys} in <b>one {@link BatchCacheLoader#reloadBatch} call and one background
     * permit per circuit-breaker shard</b>, re-arming each entry's own declared hard and soft
     * lifetimes — the batch counterpart of {@link #renew(String, CacheLoader)}.
     *
     * <p>Absent, hard-expired and invalidated keys answer {@link WarmOutcome#ABSENT_OR_EXPIRED}
     * without being requested from the source: a renewal replaces residents, it never resurrects a
     * key. Key validation is all-or-nothing (any null or blank element throws
     * {@link IllegalArgumentException}); duplicates collapse in first-seen order.
     *
     * <pre>{@code
     * zeta.warm().renewAll(flashSaleKeys, productRepo::findAllByKeys);
     * }</pre>
     *
     * @param cacheKeys the business keys to renew (all-or-nothing validation; duplicates collapse)
     * @param loader    the batch background loader
     * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
     * @throws IllegalArgumentException when any element of {@code cacheKeys} is null or blank
     * @throws NullPointerException     when {@code cacheKeys} or {@code loader} is {@code null}
     */
    CompletionStage<Map<String, WarmOutcome>> renewAll(Collection<String> cacheKeys, BatchCacheLoader<?> loader);

    /**
     * Resolve the effective policy for a business key: exact pattern, else longest declared prefix,
     * else {@link #defaultPolicy()}. The answer is the loader-free {@link KeyPolicyView}: a resolved
     * policy names its loader, and handing that loader out would let a caller bypass SingleFlight,
     * the background permit limiter, the circuit breaker and the version guard. Load through the
     * warming verbs instead.
     *
     * <pre>{@code
     * KeyPolicyView policy = zeta.warm().resolve("users:vip:42");
     * if (policy.hasLoader() && policy.prewarm() != HeatTrigger.OFF) {
     *   zeta.warm().prewarm("users:vip:42");
     * }
     * }</pre>
     *
     * @param cacheKey the business key
     * @return the resolved TTL, triggers, sources and loader presence
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     */
    KeyPolicyView resolve(String cacheKey);

    /**
     * Resolve what one declared pattern says, including everything it inherited from its nearest
     * wider prefix. An undeclared pattern answers {@link #defaultPolicy()}.
     *
     * @param pattern the pattern as registered ({@code "users:*"} or an exact key)
     * @return the resolved TTL, triggers, sources and loader presence
     * @throws IllegalArgumentException when {@code pattern} is blank, {@code "*"}, or has a
     *                                  non-trailing {@code '*'}
     */
    KeyPolicyView resolvePattern(String pattern);

    /**
     * The global default policy applied to keys matching no declared pattern.
     *
     * @return the global default policy
     */
    KeyPolicyView defaultPolicy();

    /**
     * Whether the global warm switch ({@code zeta.warm.enabled}) is currently on.
     *
     * @return whether proactive warming and keep-warm are enabled
     */
    boolean isEnabled();

    /**
     * Whether a local keep-warm renewal task is currently armed for the business key. A state
     * query, not a policy judgment: it never arms, re-arms or probes anything.
     *
     * @param cacheKey the business key
     * @return whether a renewal cycle is waiting for the key
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     */
    boolean isKeepWarmArmed(String cacheKey);
  }

  /**
   * Diagnostic and maintenance view over the single L1 table: read-only entry snapshots
   * ({@link Unsafe#entries()}), pending Caffeine cleanup ({@link Unsafe#cleanUp()}), and
   * in-flight deduplication invalidation ({@link Unsafe#forgetDedup(String...)}).
   *
   * <p>Deletes, puts and loads that must respect version stamping, peer broadcast or admission
   * belong on the data verbs.
   *
   * @return the diagnostic and maintenance view
   */
  Unsafe unsafe();

  /**
   * L1 statistics snapshot: request hit/miss counters, eviction count and
   * estimated size. Raw Caffeine stats and size go through {@link #unsafe()}.
   *
   * @return the statistics snapshot (never {@code null})
   */
  ZetaCacheStats stats();

  /**
   * Detection-observation and mode-specific feed view: local-TopK and cluster-lease heat queries,
   * plus {@link TagMode} feed overloads ({@link Detector#tag(String, long, TagMode)}). Heat queries
   * answer {@code false} (and {@code null} for a lease) when no heat source is wired;
   * {@code localTopKeys} answers with an empty list when no detector is wired.
   *
   * @return the detection view
   */
  Detector detector();

  /**
   * Diagnostic and maintenance view over the single L1 Caffeine table.
   *
   * <p>Exposes read-only {@link EntryView} snapshots (never raw internal entry wrappers),
   * maintenance cleanup, and in-flight deduplication invalidation for external recovery paths.
   */
  interface Unsafe {
    /**
     * Read-only {@link EntryView} snapshots of currently resident L1 entries.
     */
    Map<String, EntryView> entries();

    /** Runs pending Caffeine maintenance (expiry, eviction, removal notifications). */
    void cleanUp();

    /**
     * Companion to a raw removal or overwrite: mark the given keys' in-flight
     * loads superseded so a leader that began before the raw mutation does not
     * commit its pre-mutation value.
     */
    void forgetDedup(String... cacheKeys);
  }

  /**
   * Detection-observation and explicit tagging view.
   */
  interface Detector {
    /** Tag a cache key with an explicit access count and recording mode. */
    void tag(String cacheKey, long count, TagMode mode);

    /** Tag a cache key once with an explicit recording mode. */
    default void tag(String cacheKey, TagMode mode) {
      tag(cacheKey, 1L, mode);
    }

    /** Batch weighted tagging under one shared mode (all-or-nothing key validation). */
    void tagAll(Map<String, Long> keyCounts, TagMode mode);

    /** Batch tagging of a collection once per key under one shared mode (all-or-nothing). */
    void tagAll(Collection<String> cacheKeys, TagMode mode);

    /** Whether the Worker cluster is currently considered healthy. */
    boolean isClusterHealthy();

    /** Number of Workers currently considered alive. */
    int aliveWorkers();
    /**
     * Check whether the local TopK currently tracks the key.
     *
     * @param cacheKey the key to inspect
     * @return {@code true} if the local detector holds the key
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     */
    boolean isLocalHot(String cacheKey);

    /**
     * Check whether a valid Worker lease currently holds the key.
     *
     * @param cacheKey the key to inspect
     * @return {@code true} for a live cluster lease
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     */
    boolean isClusterHot(String cacheKey);

    /**
     * Check whether either heat source holds the key.
     *
     * @param cacheKey the key to inspect
     * @return {@code true} for a live cluster lease or local TopK membership
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     */
    boolean isHot(String cacheKey);

    /**
     * The live cluster lease governing {@code cacheKey}: its owner, epoch, decision version and the
     * instant this node observed the grant — or {@code null} when the key is cold here, holds only a
     * COOL tombstone, or this deployment has no Worker plane.
     *
     * <p>A read-only projection for operators and audits. It records no access, prunes nothing and
     * never grants heat, so it is safe to call from an actuator endpoint or a dashboard on a request
     * path.
     *
     * @param cacheKey the key to inspect
     * @return the live HOT lease, or {@code null}
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     */
    @Nullable
    HeatLease clusterLease(String cacheKey);

    /**
     * Read-only snapshot of the top {@code limit} local hot keys, ordered by
     * frequency. A negative limit is rejected before the detector lookup; {@code 0} returns an
     * empty list, as does a deployment with no local detector wired.
     *
     * @param limit the maximum number of top keys to return; must not be negative
     * @return the top N snapshot, or an empty list if no detector is available
     * @throws IllegalArgumentException when {@code limit} is negative
     */
    List<TopKey> localTopKeys(int limit);
  }
}
