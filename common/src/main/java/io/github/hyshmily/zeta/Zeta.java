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

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.cache.EntryView;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BatchCacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.PutPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.RefreshPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.exception.ZetaModeException;
import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.model.ZetaCacheStats;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Public facade of the Zeta library — the sole API entry point, shaped as
 * the Caffeine-style minimal surface: four data verbs
 * (<b>get / put / invalidate / refresh</b>), each with one closed options record
 * ({@link GetPolicy}, {@link PutPolicy},
 * {@link InvalidatePolicy}, {@link RefreshPolicy}), their batch forms ({@code getAll}, {@code putAll},
 * {@code invalidateAll}, {@code clearPrefix}, {@code clearAll}, {@code refreshAll}), the
 * cache-only request read {@code lookup} / {@code lookupAll}, the stats-quiet {@code peek} probes
 * and the low-frequency administrative views.
 *
 * <ul>
 *   <li><b>Data plane</b> (this interface): reads return the generic value
 *       directly — {@code null} = miss ("no value this time"); a loader's
 *       {@code null} result is <b>never cached</b> (no entry is written, the
 *       next read re-invokes the loader). A {@code null} options argument
 *       selects the same policy as the verb's no-options overload. Batch reads
 *       ({@link #getAll(Collection, BatchCacheLoader, GetPolicy)}) load misses and
 *       refresh soft-expired entries in one source call per circuit-breaker shard,
 *       omitting keys with no value (missing key = miss). The cache-only request read
 *       ({@link #lookup(String, boolean)}) serves fresh L1 values and counts hits and misses
 *       without loading or refreshing. A refresh renews a value without
 *       touching the entry's lifecycle policy; a TTL change is a {@code put}.</li>
 *   <li><b>Key addressing</b>: a key is the business {@code String} the caller wrote — there is no
 *       envelope and nothing to encode. An annotated method's {@code key} expression produces that
 *       same string, so {@code zeta.invalidate("users:42")} addresses exactly the entry a
 *       {@code @ZetaCached(key = "'users:' + #id")} read wrote, and every observer — a
 *       {@code CacheLoader}, a {@code SyncEvent}, a heat lease, a Worker decision — receives the
 *       same text. A key scheme that sweeps or groups by prefix must therefore separate its
 *       segments itself ({@code "users:"}, not {@code "users"}).</li>
 *   <li><b>Raw escape hatch</b>: {@link #unsafe()} exposes the single L1
 *       table (Caffeine {@code Cache<String, CacheEntry>}) for callers whose
 *       needs do not fit the verbs — eviction introspection, bulk scans,
 *       diagnostic reads. One-off loaders and readers travel with the call;
 *       there is no second cache API to learn.</li>
 *   <li><b>Sub-planes</b> ({@link #warm()}, {@link #detector()}, {@link #stats()},
 *       {@link #unsafe()}): proactive async warming/renewal and warming policy inspection,
 *       local/cluster heat queries, L1 statistics, and the raw Caffeine escape hatch behind
 *       zero-allocation views (Caffeine's {@code Cache.policy()} pattern).</li>
 * </ul>
 *
 * <p>
 * <b>Sync semantics:</b> {@code sync} knobs ({@link PutPolicy#synced()},
 * {@link RefreshPolicy#synced()}, {@link InvalidatePolicy#localOnly()}) control <b>cross-instance
 * synchronization</b> — a fire-and-forget fan-out tolerated by TTL convergence,
 * never a blocking wait for peer acknowledgement.
 *
 * <p>
 * <b>Argument validation:</b> blank or null keys, null required callbacks or collections,
 * and negative TTLs or top-K limits are rejected before any cache work — {@link IllegalArgumentException}
 * for a null or blank key, a non-positive tag count, a negative TTL, a negative top-K limit or another invalid
 * value; {@link NullPointerException} for a null required callback, value or collection
 * argument. A read policy's TTL suppliers are lazy (see {@link GetPolicy}); a negative
 * result is rejected when the read first needs that TTL, because a plain cache hit never
 * evaluates the supplier at all.
 *
 * <p>
 * <b>Thread safety:</b> all methods are thread-safe. A read is linearized at its own
 * lookup and is not re-evaluated against later mutations: a {@code get} whose loader is
 * already running may return the value it loaded even though a concurrent {@code put},
 * {@code refresh} or invalidation has since landed. The newer mutation owns the L1 entry;
 * the in-flight caller is neither cancelled nor made to wait for the mutation.
 *
 * <p>
 * <b>Deployment modes:</b> depending on the runtime mode some services may be
 * absent. In Worker-only mode the data plane throws {@link ZetaModeException}
 * (or returns empty/zero where documented) and the administrative views
 * degrade the same way.
 *
 * <p>
 * The default implementation is {@link DefaultZeta} (wired by
 * {@code ZetaFacadeAutoConfiguration}); the engine behind it is
 * {@code HotKeyCache} over one Caffeine {@code Cache<String, CacheEntry>}.
 *
 * <h2>Quick start</h2>
 * <pre>{@code
 * // Read-through (single key and batch — one source call per circuit-breaker shard)
 * User user = zeta.get("users:42", () -> repo.findById(42L));
 * Map<String, User> users = zeta.getAll(keys, repo::findAllByKeys, GetPolicy.ofTtl(Duration.ofMinutes(5)));
 *
 * // Cache write and invalidation
 * zeta.put("users:42", updated, PutPolicy.synced(Duration.ofMinutes(5)));
 * zeta.invalidate("users:42");
 * zeta.clearPrefix("users:");
 *
 * // Value-only refresh and proactive async warming
 * zeta.refreshAll(keys, repo::findAllByKeys, RefreshPolicy.synced());
 * zeta.warm().prewarmAll(keys, repo::findAllByKeys);
 * }</pre>
 */
@SuppressWarnings("unused")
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

  /**
   * Tag a cache key with an explicit access count and recording mode — the canonical
   * single-key tagging primitive.
   *
   * <p>{@link TagMode#RECORD} feeds the shared {@code WaveCounter}, so the hint is merged
   * with concurrent reads and reported on the normal tide; {@code DETECT_ONLY} updates the
   * local sketch directly, and {@code REPORT_ONLY} publishes directly. No mode touches the L1
   * cache or invokes a reader.
   *
   * <p>Fire-and-forget: a saturated or shedding detector drops the hint instead of throwing.
   *
   * @param cacheKey the key to tag (must not be null or blank)
   * @param count    the number of accesses to add (must be positive)
   * @param mode     how much of the pipeline to run (never {@code null})
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when {@code cacheKey} is null/blank or {@code count} is not positive
   * @throws NullPointerException     when {@code mode} is {@code null}
   */
  void tag(String cacheKey, long count, TagMode mode);

  /**
   * Tag a cache key once on the full pipeline ({@link TagMode#RECORD}).
   *
   * @param cacheKey the key to tag (must not be null or blank)
   */
  default void tag(String cacheKey) {
    tag(cacheKey, 1L, TagMode.RECORD);
  }

  /**
   * Tag a cache key once with an explicit recording mode.
   *
   * @param cacheKey the key to tag (must not be null or blank)
   * @param mode     how much of the pipeline to run (never {@code null})
   */
  default void tag(String cacheKey, TagMode mode) {
    tag(cacheKey, 1L, mode);
  }

  /**
   * Tag a cache key {@code count} times on the full pipeline ({@link TagMode#RECORD}).
   *
   * @param cacheKey the key to tag (must not be null or blank)
   * @param count    the number of accesses to add (must be positive)
   */
  default void tag(String cacheKey, long count) {
    tag(cacheKey, count, TagMode.RECORD);
  }

  /**
   * Batch form of {@link #tag(String, long, TagMode)}: record weighted access counts for
   * multiple keys under one shared mode.
   *
   * <p>Validation is all-or-nothing: every key and count is checked before the snapshot
   * reaches the counter. A null/blank key or a non-positive count rejects the whole call;
   * an empty map is a no-op after the mode and deployment checks. The facade copies the
   * map while validating, so a concurrent caller mutation cannot inject an unchecked row.
   *
   * @param keyCounts a map of cacheKey to a positive access count (never {@code null})
   * @param mode      how much of the pipeline to run (never {@code null})
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when any key is null/blank or any count is not positive
   * @throws NullPointerException     when {@code keyCounts}, {@code mode} or a count value is {@code null}
   */
  void tagAll(Map<String, Long> keyCounts, TagMode mode);

  /**
   * Batched weighted tagging on the full pipeline ({@link TagMode#RECORD}).
   *
   * @param keyCounts a map of cacheKey to a positive access count (never {@code null})
   */
  default void tagAll(Map<String, Long> keyCounts) {
    tagAll(keyCounts, TagMode.RECORD);
  }

  /**
   * Batched tagging on the full pipeline ({@link TagMode#RECORD}), one tag per key.
   *
   * @param cacheKeys the keys to tag; every element must be non-blank (never {@code null})
   */
  default void tagAll(Collection<String> cacheKeys) {
    tagAll(cacheKeys, TagMode.RECORD);
  }

  /**
   * Batch tag a collection of keys once each under one shared mode. Duplicate keys are summed into
   * one count in a single pass, and the whole batch is validated before any count is recorded.
   *
   * @param cacheKeys the keys to tag; every element must be non-blank (never {@code null})
   * @param mode      how much of the pipeline to run (never {@code null})
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when any element is null or blank
   * @throws NullPointerException     when {@code cacheKeys} or {@code mode} is {@code null}
   */
  void tagAll(Collection<String> cacheKeys, TagMode mode);

  /**
   * Inspect the resident L1 value without loading, refreshing, counting a request or feeding
   * hot-key detection — the diagnostic counterpart of {@link #get}.
   *
   * <p>A soft-expired entry is served as-is: no refresh is armed and no request is counted. A
   * hard-expired entry is evicted and answers {@code null}, as does an absent key. A request path
   * uses {@link #get} (read-through) or {@link #lookup(String, boolean)} (cache-only).
   *
   * @param cacheKey the key to look up
   * @param <T>      the value type
   * @return the resident value, or {@code null} when none is servable
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  <T> @Nullable T peek(String cacheKey);

  /**
   * Type-safe counterpart of {@link #peek(String)}: returns the resident L1 value when it is an
   * instance of {@code type}, or {@code null} when absent, hard-expired, or of another type.
   *
   * @param cacheKey the key to look up
   * @param type     the expected value class (never {@code null})
   * @param <T>      the value type
   * @return the resident value cast to {@code type}, or {@code null}
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   * @throws NullPointerException     when {@code type} is {@code null}
   */
  <T> @Nullable T peek(String cacheKey, Class<T> type);

  /**
   * Inspect the resident entry without loading, refreshing, counting a request or feeding detection —
   * the diagnostic counterpart of {@link #peek(String)}.
   *
   * <p>The same quiet probe, answered as a snapshot: the value, the {@code dataVersion} the entry was
   * stamped with, both remaining lifetimes and the two expiry judgments as of this call. It exists so
   * a dashboard or an audit can read an entry without reaching through {@link #unsafe()} into the raw
   * {@link CacheEntry} and re-deriving the arithmetic against the monotonic clock itself.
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
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  @Nullable
  EntryView peekEntry(String cacheKey);

  /**
   * Batch form of {@link #peek(String)}: quietly inspects each distinct valid key against one
   * monotonic clock sample without loading, refreshing, counting requests or feeding hot-key
   * detection.
   *
   * <p>Null and blank keys are skipped and duplicates collapse in first-seen order. Hard-expired
   * entries are evicted and omitted from the result map; soft-expired entries are returned as-is
   * without triggering a refresh.
   *
   * <pre>{@code
   * Map<String, User> cached = zeta.peekAll(List.of("users:1", "users:2"));
   * }</pre>
   *
   * @param cacheKeys the keys to inspect; null and blank elements are skipped
   * @param <T>       the value type
   * @return an insertion-ordered map of key → resident value; absent or hard-expired keys are omitted
   * @throws ZetaModeException    when no cache is available (Worker-only mode)
   * @throws NullPointerException when {@code cacheKeys} is {@code null}
   */
  <T> Map<String, T> peekAll(Collection<String> cacheKeys);

  /**
   * Type-safe batch counterpart of {@link #peekAll(Collection)}: quietly inspects each distinct
   * valid key against one monotonic clock sample, omitting absent, hard-expired, and mismatched-type
   * entries.
   *
   * @param cacheKeys the keys to inspect; null and blank elements are skipped
   * @param type      the expected value class (never {@code null})
   * @param <T>       the value type
   * @return an insertion-ordered map of key → resident value matching {@code type}
   * @throws ZetaModeException    when no cache is available (Worker-only mode)
   * @throws NullPointerException when {@code cacheKeys} or {@code type} is {@code null}
   */
  <T> Map<String, T> peekAll(Collection<String> cacheKeys, Class<T> type);

  /**
   * Batch form of {@link #peekEntry(String)}: quietly snapshots each distinct valid key against one
   * monotonic clock sample without loading, refreshing, counting requests or feeding detection.
   *
   * <p>Null and blank keys are skipped and duplicates collapse in first-seen order. Hard-expired
   * entries are evicted and omitted from the result map; soft-expired entries are returned with
   * {@link EntryView#isStale()} set.
   *
   * <pre>{@code
   * Map<String, EntryView> views = zeta.peekEntries(keys);
   * views.forEach((k, view) -> log.debug("{} fresh={} remainingMs={}", k, view.isFresh(), view.remainingHardMs()));
   * }</pre>
   *
   * @param cacheKeys the keys to inspect; null and blank elements are skipped
   * @return an insertion-ordered map of key → {@link EntryView}; absent or hard-expired keys are omitted
   * @throws ZetaModeException    when no cache is available (Worker-only mode)
   * @throws NullPointerException when {@code cacheKeys} is {@code null}
   */
  Map<String, EntryView> peekEntries(Collection<String> cacheKeys);

  /**
   * Request-path cache-only read: serves a fresh resident L1 value and counts it exactly as a
   * {@link #get} hit would, or counts one request miss and answers {@code null} — with no loader.
   *
   * <p><b>Fresh-only, cache-aside read.</b> The call returns a value only when the entry is resident
   * and neither hard- nor soft-expired. An absent, hard-expired, soft-expired or empty entry counts
   * one request miss and returns {@code null}; a hard-expired entry is evicted on the way out and a
   * soft-expired entry stays resident (another read may still serve it as stale). It never invokes
   * a loader, enters SingleFlight, consults a circuit breaker, arms a background refresh or offers
   * warming, and it takes no TTL options: freshness belongs to the entry writer ({@link #put} or a
   * read-through loader), not to this read.
   *
   * <p><b>A hit is counted like a {@code get} hit.</b> {@code requestHits} increments and the access
   * is recorded; {@code report} controls only whether the hit enters the Worker reporting plane
   * (local detection still observes it, as for {@code get}). A miss increments {@code requestMisses}
   * and records no access (a key seen only through misses is invisible to detection until a value is
   * served). Unlike {@link #peek(String)}, this is the table's normal read path, so real request
   * traffic counts toward L1 recency.
   *
   * <p><b>This is the request read, not a probe.</b> On {@code null} the caller loads and processes
   * its own value and stores it with {@link #put}; do not follow {@code null} with
   * {@link #get(String, CacheLoader, GetPolicy)} — that counts the same miss twice. A cache-aside
   * load has no SingleFlight coalescing, and the subsequent {@code put} is an explicit write that
   * does not consult a loader's {@code isCacheable}. Under this verb a soft-expired entry is never
   * served stale without a refresh; a concurrent {@code get} with a loader may still serve it stale
   * and refresh it.
   *
   * <p>{@code report = false} keeps a served hit out of the Worker detection plane (a maintenance
   * read); the default overload passes {@code true}.
   *
   * <pre>{@code
   * User user = zeta.lookup("users:42");
   * if (user == null) {
   *   user = repo.loadAndProcess(42L);
   *   zeta.put("users:42", user, PutPolicy.ofTtl(Duration.ofMinutes(5), Duration.ofSeconds(30)));
   * }
   * }</pre>
   *
   * @param cacheKey the business key to read
   * @param report   whether a served hit enters the Worker reporting plane
   * @param <V>      the value type
   * @return the fresh resident value, or {@code null} on a miss
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  <V> @Nullable V lookup(String cacheKey, boolean report);

  /**
   * Cache-only request read with detection reporting enabled — shorthand for
   * {@link #lookup(String, boolean)} with {@code report = true}.
   *
   * @param cacheKey the business key to read
   * @param <V>      the value type
   * @return the fresh resident value, or {@code null} on a miss
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  default <V> @Nullable V lookup(String cacheKey) {
    return lookup(cacheKey, true);
  }

  /**
   * Batch form of {@link #lookup(String, boolean)}: one monotonic clock sample for the whole call,
   * one request hit and access record per fresh served value, one request miss per key that cannot
   * serve, and an insertion-ordered map of the served values.
   *
   * <p>Null and blank keys are skipped and duplicates collapse in first-seen order; each distinct
   * valid key is counted exactly once. Absent, hard-expired, soft-expired and empty entries are
   * misses and omitted from the result map (hard-expired entries are evicted; soft-expired entries
   * stay resident). Like the single-key form it never loads, enters SingleFlight, consults a circuit
   * breaker, refreshes or warms, and a key omitted from the result is the caller's cue to
   * load and store it with {@link #put}; do not pass those misses to {@link #get} or
   * {@link #getAll}, or the miss is counted twice.
   *
   * <pre>{@code
   * Map<String, User> cached = zeta.lookupAll(List.of("users:1", "users:2"));
   * }</pre>
   *
   * @param cacheKeys the keys to read; null and blank elements are skipped and duplicates collapsed
   * @param report    whether served hits enter the Worker reporting plane
   * @param <V>       the value type
   * @return an insertion-ordered map of key → fresh resident value; misses are omitted
   * @throws ZetaModeException    when no cache is available (Worker-only mode)
   * @throws NullPointerException when {@code cacheKeys} is {@code null}
   */
  <V> Map<String, V> lookupAll(Collection<String> cacheKeys, boolean report);

  /**
   * Batch cache-only request read with detection reporting enabled — shorthand for
   * {@link #lookupAll(Collection, boolean)} with {@code report = true}.
   *
   * @param cacheKeys the keys to read; null and blank elements are skipped
   * @param <V>       the value type
   * @return an insertion-ordered map of key → fresh resident value; misses are omitted
   * @throws ZetaModeException    when no cache is available (Worker-only mode)
   * @throws NullPointerException when {@code cacheKeys} is {@code null}
   */
  default <V> Map<String, V> lookupAll(Collection<String> cacheKeys) {
    return lookupAll(cacheKeys, true);
  }

  /**
   * One-off get with a typed loader: the loader (including its
   * {@link CacheLoader#isCacheable admission} decision) travels with the
   * call; options carry only TTL/semantics overrides. The admission filter
   * is derived from the loader's {@code isCacheable}, so a caller cannot
   * override it through the read options; {@code GetPolicy} carries no
   * filter at all.
   *
   * <p><b>Read-through only.</b> There is no {@code get(key)} overload without a source: this verb
   * always loads on a miss so the answer can be produced under SingleFlight, the pre-read version
   * stamp and the loader's admission. A request-path cache-aside read whose source the caller owns
   * is {@link #lookup(String, boolean)} (fresh-only, counted, no load); {@link #peek(String)} is
   * the stats-quiet diagnostic probe and must not serve a request path (a hot key read only through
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
   * <p>The options' TTL suppliers are lazy: a plain cache hit never evaluates
   * them, and a negative result is rejected with
   * {@link IllegalArgumentException} when the read first needs that TTL.
   *
   * <pre>{@code
   * CacheLoader<String, User> loader = CacheLoader.admitting(
   *     key -> repo.findByKey(key),
   *     (key, user) -> !user.isDraft()
   * );
   * User user = zeta.get("users:42", loader, GetPolicy.ofTtl(Duration.ofMinutes(5), Duration.ofSeconds(30)));
   * }</pre>
   *
   * @param cacheKey the key to retrieve
   * @param loader   the value loader for cache misses / refreshes
   * @param options  the per-invocation read options ({@code null} =
   *                 {@link GetPolicy#defaults()})
   * @param <V>      the value type
   * @return the cached or loaded value; {@code null} = miss
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws NullPointerException     when {@code loader} or {@code options}-carried callbacks are
   *                                  {@code null}
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  <V> @Nullable V get(String cacheKey, CacheLoader<String, V> loader, @Nullable GetPolicy options);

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
   * User user = zeta.get("users:42", () -> repo.findById(42L), GetPolicy.ofTtl(Duration.ofMinutes(5)));
   * }</pre>
   *
   * @param cacheKey the key to retrieve
   * @param reader   the zero-argument value supplier for cache misses and background refreshes
   * @param options  the per-invocation read options ({@code null} =
   *                 {@link GetPolicy#defaults()})
   * @param <V>      the value type
   * @return the cached or loaded value; {@code null} = miss
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws NullPointerException     when {@code reader} is {@code null}
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   */
  <V> @Nullable V get(String cacheKey, Supplier<V> reader, @Nullable GetPolicy options);

  /**
   * Get with a typed loader and the default read options.
   *
   * @param cacheKey the key to retrieve
   * @param loader   the value loader
   * @param <V>      the value type
   * @return the cached or loaded value; {@code null} = miss
   * @throws ZetaModeException when no cache is available (Worker-only mode)
   */
  default <V> @Nullable V get(String cacheKey, CacheLoader<String, V> loader) {
    return get(cacheKey, loader, GetPolicy.defaults());
  }

  /**
   * Get with a plain reader and the default read options.
   *
   * @param cacheKey the key to retrieve
   * @param reader   the value supplier for cache misses
   * @param <V>      the value type
   * @return the cached or loaded value; {@code null} = miss
   * @throws ZetaModeException when no cache is available (Worker-only mode)
   */
  default <V> @Nullable V get(String cacheKey, Supplier<V> reader) {
    return get(cacheKey, reader, GetPolicy.defaults());
  }

  /**
   * Batch get through a {@link BatchCacheLoader}: misses are resolved by <b>one source call per
   * circuit-breaker shard</b> ({@link BatchCacheLoader#loadBatch}), soft-expired hits under
   * {@link io.github.hyshmily.zeta.cache.cachesupport.policy.StalePolicy#SOFT_REFRESH} are
   * refreshed in the background by one call per shard ({@link BatchCacheLoader#reloadBatch}), and
   * L1 storage admission is consulted per key ({@link BatchCacheLoader#isCacheable}).
   *
   * <p>Because {@link BatchCacheLoader} is a {@link FunctionalInterface}, plain lambdas and method
   * references ({@code zeta.getAll(keys, repo::findAllByIds)}) work directly with default
   * admit-all semantics; use {@link BatchCacheLoader#admitting} or
   * {@link BatchCacheLoader#reloading} when custom admission or a separate reload seam is needed.
   *
   * <p>All keys share one read context whose TTL suppliers remain lazy — a batch of pure fresh hits
   * evaluates no TTL supplier. Null and blank keys are skipped and omitted from the result. A key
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
   *     repo::findAllByKeys,
   *     GetPolicy.ofTtl(Duration.ofMinutes(5), Duration.ofSeconds(30))
   * );
   *
   * // Custom per-key admission and separate stateless reload seam
   * BatchCacheLoader<String, User> loader = BatchCacheLoader.reloading(
   *     keys -> repo.findAllInTx(keys),
   *     repo::findAllReadOnly,
   *     (key, user) -> !user.isDraft()
   * );
   * Map<String, User> admitted = zeta.getAll(keys, loader, GetPolicy.defaults().callerRuns());
   * }</pre>
   *
   * @param cacheKeys the keys to retrieve; null and blank elements are skipped and duplicates
   *                  collapsed in first-seen order
   * @param loader    the batch loader for misses, admission and background refreshes
   * @param options   the shared per-invocation read options ({@code null} =
   *                  {@link GetPolicy#defaults()})
   * @param <V>       the value type
   * @return a map of key → loaded or cached value; keys with no value are omitted
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws NullPointerException     when {@code cacheKeys} or {@code loader} is {@code null}
   * @throws IllegalArgumentException when a TTL in {@code options} is negative, rejected when the
   *                                  read first needs that TTL
   * @throws RuntimeException         the first failure; remaining keys and healthy shards are still
   *                                  processed and distinct secondary failures attached as
   *                                  suppressed
   */
  <V> Map<String, V> getAll(
    Collection<String> cacheKeys,
    BatchCacheLoader<String, V> loader,
    @Nullable GetPolicy options
  );

  /**
   * Batch get with the default read options — see
   * {@link #getAll(Collection, BatchCacheLoader, GetPolicy)}.
   *
   * @param cacheKeys the keys to retrieve; null and blank elements are skipped
   * @param loader    the batch loader for misses, admission and background refreshes
   * @param <V>       the value type
   * @return a map of key → loaded or cached value; keys with no value are omitted
   * @throws ZetaModeException when no cache is available (Worker-only mode)
   */
  default <V> Map<String, V> getAll(Collection<String> cacheKeys, BatchCacheLoader<String, V> loader) {
    return getAll(cacheKeys, loader, GetPolicy.defaults());
  }

  /**
   * Pure cache write. There is no business writer and no load: "mutate the
   * source, then update the cache" orchestration belongs to the caller.
   * The default is local-only;
   * {@link PutPolicy#synced()} upgrades the call to a version-stamped
   * cluster write: the writer bumps a {@code dataVersion}, applies the value
   * locally, and tells peers to <b>drop</b> the key at that version. The value
   * never travels — a peer removes its copy and reloads the key through its own
   * loader on the next read. Transaction-aware: inside a Spring transaction the
   * write waits for commit (rollback drops it).
   *
   * <p>
   * {@code put(key, null)} throws {@link NullPointerException} — null is
   * never cached. A put re-declares the lifetime; the entry's existing
   * durations are replaced by this call's TTLs, and heat has no vote. Values are
   * stored as-is (no value codec).
   *
   * <pre>{@code
   * // Local-only write with configured defaults
   * zeta.put("users:42", user);
   *
   * // Cluster-synced write with explicit hard and soft TTLs (peers drop their copy)
   * zeta.put("users:42", user, PutPolicy.synced(Duration.ofMinutes(5), Duration.ofSeconds(30)));
   * }</pre>
   *
   * @param cacheKey the key to write
   * @param value    the value to cache (never {@code null})
   * @param options  the write options ({@code null} = {@link PutPolicy#defaults()})
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws NullPointerException     when value is {@code null} (null is never
   *                                  cached)
   * @throws IllegalArgumentException when a TTL is negative
   */
  void put(String cacheKey, Object value, @Nullable PutPolicy options);

  /**
   * Pure cache write with default options (no TTL override, local-only).
   * Equivalent to {@code put(cacheKey, value, PutPolicy.defaults())}.
   *
   * @param cacheKey the key to write
   * @param value    the value to cache (never {@code null})
   * @throws ZetaModeException    when no cache is available (Worker-only mode)
   * @throws NullPointerException when value is {@code null}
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
   * empty map is a no-op after the shared options and deployment mode are
   * validated: an invalid TTL still fails.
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
   *
   * @param entries the keys and values to write; every key must be non-blank and
   *                every value non-null
   * @param options the shared write options ({@code null} =
   *                {@link PutPolicy#defaults()})
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when a key is null/blank or a TTL is
   *                                  negative
   * @throws NullPointerException     when the map or a value is null
   */
  void putAll(Map<String, ?> entries, @Nullable PutPolicy options);

  /**
   * Batch write with default options (no TTL override, local-only).
   * Equivalent to {@code putAll(entries, PutPolicy.defaults())}.
   *
   * @param entries the keys and values to write
   */
  default void putAll(Map<String, ?> entries) {
    putAll(entries, PutPolicy.defaults());
  }

  /**
   * Invalidate a single key from L1. Sync is <b>on</b> by default
   * (correctness semantics: peers drop their copy immediately); turning it
   * off with {@link InvalidatePolicy#localOnly()} leaves cluster convergence
   * to hard-TTL expiry and is only correct for single-instance deployments.
   *
   * <p><b>Peer convergence is best-effort and bounded by TTL, not by latency.</b>
   * Outside an active transaction this node's entry is removed synchronously; inside one,
   * the default {@code immediate=false} defers the removal to {@code afterCommit} (pass
   * {@link InvalidatePolicy#bothImmediate()} to bypass the deferral). The deferral also
   * covers {@link InvalidatePolicy.Scope#REMOTE}: a rollback sends no peer invalidation at
   * all. Peers are told through a fire-and-forget broadcast with no publisher confirms.
   * A peer that misses the message stays stale until
   * the entry's remaining hard TTL expires (default 5min; heat never alters entry TTLs). A read
   * already in flight when the removal runs may still return the value it
   * loaded, but that value is not stored.
   *
   * <pre>{@code
   * // Default: evict locally and broadcast to peers (deferred to afterCommit in a transaction)
   * zeta.invalidate("users:42");
   *
   * // Bypass transaction deferral and evict immediately
   * zeta.invalidate("users:42", InvalidatePolicy.bothImmediate());
   *
   * // Local-only eviction (single-instance deployment)
   * zeta.invalidate("users:42", InvalidatePolicy.localOnly());
   * }</pre>
   *
   * @param cacheKey the key to invalidate
   * @param options  the invalidation options ({@code null} =
   *                 {@link InvalidatePolicy#defaults()})
   * @throws ZetaModeException when no cache is available (Worker-only mode)
   */
  void invalidate(String cacheKey, @Nullable InvalidatePolicy options);

  /**
   * Invalidate one key with the default options (cluster sync on).
   *
   * @param cacheKey the key to invalidate
   * @throws ZetaModeException when no cache is available (Worker-only mode)
   */
  default void invalidate(String cacheKey) {
    invalidate(cacheKey, InvalidatePolicy.defaults());
  }

  /**
   * Invalidate a collection of keys from L1 — see
   * {@link #invalidate(String, InvalidatePolicy)}. Null and blank elements are
   * skipped and duplicate keys are collapsed in first-seen order (an all-invalid
   * collection is a no-op), so a batch built from a query result needs no
   * pre-filtering or deduplication.
   *
   * @param cacheKeys the keys to invalidate
   * @param options   the invalidation options ({@code null} =
   *                  {@link InvalidatePolicy#defaults()})
   * @throws ZetaModeException when no cache is available (Worker-only mode)
   */
  void invalidateAll(Collection<String> cacheKeys, @Nullable InvalidatePolicy options);

  /**
   * Invalidate a collection of keys with the default options (cluster sync on).
   *
   * @param cacheKeys the keys to invalidate; null and blank elements are skipped
   * @throws ZetaModeException when no cache is available (Worker-only mode)
   */
  default void invalidateAll(Collection<String> cacheKeys) {
    invalidateAll(cacheKeys, InvalidatePolicy.defaults());
  }

  /**
   * Clear the whole L1 cache across the cluster: remove every local entry and
   * send exactly one {@code INVALIDATE_ALL} message, independent of how many
   * keys this instance holds.
   *
   * <p>This is the table-wide flush. It is deliberately <b>not</b> a prefix clear:
   * the annotation verbs keep every operation scoped to the keys they address, and
   * {@link #clearPrefix(String, InvalidatePolicy)} sweeps one key family without touching the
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
   * @throws ZetaModeException when no cache is available (Worker-only mode)
   */
  void clearAll(@Nullable InvalidatePolicy options);

  /**
   * Clear the whole L1 cache across the cluster with the default invalidation
   * options — see {@link #clearAll(InvalidatePolicy)}.
   *
   * @throws ZetaModeException when no cache is available (Worker-only mode)
   */
  default void clearAll() {
    clearAll(InvalidatePolicy.defaults());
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
   * zeta.clearPrefix("users:");
   *
   * // Sweep locally and immediately without broadcasting
   * zeta.clearPrefix("users:", InvalidatePolicy.localOnly().withImmediate(true));
   * }</pre>
   *
   * @param prefix  the business key prefix; must not be null or blank
   * @param options the invalidation options ({@code null} = defaults)
   * @throws IllegalArgumentException when {@code prefix} is null or blank
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   */
  void clearPrefix(String prefix, @Nullable InvalidatePolicy options);

  /**
   * Clear every local entry under {@code prefix}, including peers, with the
   * default invalidation options.
   *
   * @param prefix the business key prefix; must not be null or blank
   */
  default void clearPrefix(String prefix) {
    clearPrefix(prefix, InvalidatePolicy.defaults());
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
   * @param cacheKey the key to refresh
   * @param reader   the zero-argument value supplier, run on the caller thread (or the after-commit
   *                 thread inside a transaction unless {@link RefreshPolicy#immediate()} is set)
   * @param policy   the refresh options ({@code null} = {@link RefreshPolicy#defaults()})
   * @param <V>      the value type
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when the key is blank
   * @throws NullPointerException     when the reader is null
   */
  <V> void refresh(String cacheKey, Supplier<V> reader, @Nullable RefreshPolicy policy);

  /**
   * Reload the given key through {@link CacheLoader#reload} and apply it under
   * the value-only contract below. The loader's
   * {@link CacheLoader#isCacheable admission} is honored: a declined value
   * (like a {@code null} reload) skips the apply and leaves the resident entry
   * untouched.
   *
   * <p><b>Value-only renewal.</b> A resident entry keeps its declared hard and soft TTL durations
   * (heat never alters entry TTLs). Only an absent or hard-expired key is rebuilt under its
   * pattern's declared {@code TtlContract} (falling back to the global default TTLs when none is
   * declared). Changing a TTL is a {@code put} (or invalidate + get), never a refresh.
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
   * CacheLoader<String, User> loader = CacheLoader.reloading(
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
   * @param <V>      the value type
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when the key is blank
   * @throws NullPointerException     when the loader is null
   */
  <V> void refresh(String cacheKey, CacheLoader<String, V> loader, @Nullable RefreshPolicy policy);

  /**
   * Refresh the given key locally.
   * Equivalent to {@code refresh(cacheKey, reader, RefreshPolicy.defaults())}.
   *
   * @param cacheKey the key to refresh
   * @param reader   the value supplier
   * @param <V>      the value type
   * @throws ZetaModeException when no cache is available (Worker-only mode)
   */
  default <V> void refresh(String cacheKey, Supplier<V> reader) {
    refresh(cacheKey, reader, RefreshPolicy.defaults());
  }

  /**
   * Refresh the given key locally through {@code CacheLoader#reload}.
   * Equivalent to {@code refresh(cacheKey, loader, RefreshPolicy.defaults())}.
   *
   * @param cacheKey the key to refresh
   * @param loader   the loader whose {@code reload} produces the value
   * @param <V>      the value type
   * @throws ZetaModeException when no cache is available (Worker-only mode)
   */
  default <V> void refresh(String cacheKey, CacheLoader<String, V> loader) {
    refresh(cacheKey, loader, RefreshPolicy.defaults());
  }

  /**
   * Reload the given key through its pattern's registered background loader and apply it under the
   * value-only contract of {@link #refresh(String, CacheLoader, RefreshPolicy)}.
   *
   * <p>The form for a caller that owns no loader of its own — an admin endpoint, a scheduled task, a
   * message handler — and only knows the key. The loader is the one the key's pattern declared in a
   * {@code ZetaWarmConfigurer} registration; a key no pattern covers falls back to the
   * registry's {@code fallbackLoader}, and a pattern that declared none is a wiring error rather
   * than a silent no-op. The pattern's
   * {@link io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader#isCacheable admission}
   * still applies, so a declined value leaves the resident entry untouched.
   *
   * @param cacheKey the key to refresh
   * @param policy   the refresh options ({@code null} = {@link RefreshPolicy#defaults()})
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when {@code cacheKey} is null or blank
   * @throws IllegalStateException    when the key's pattern declares no background loader
   */
  void refresh(String cacheKey, @Nullable RefreshPolicy policy);

  /**
   * Refresh the given key locally through its pattern's registered background loader.
   * Equivalent to {@code refresh(cacheKey, RefreshPolicy.defaults())}.
   *
   * @param cacheKey the key to refresh
   * @throws ZetaModeException     when no cache is available (Worker-only mode)
   * @throws IllegalStateException when the key's pattern declares no background loader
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
   * rest attached as suppressed. A submission failure stops further submission
   * but still waits for every task already accepted before rethrowing.
   *
   * <p>Argument validation (blank key, null loader) runs before any task is
   * submitted, so a caller error never enters the fan-out. The validated entries
   * are snapshotted before submission: a concurrent map mutation cannot inject
   * an unvalidated key or loader between validation and dispatch. The mode check
   * runs even for an empty map.
   *
   * <p>The fan-out runs on the injected refresh executor, whose admission
   * policy owns back-pressure; a rejected submission stops the fan-out and is
   * reported after every accepted task settles. A single-entry batch runs
   * inline on the calling thread.
   *
   * @param loaders a map of key → value supplier
   * @param policy  the shared refresh options ({@code null} = {@link RefreshPolicy#defaults()})
   * @throws ZetaModeException        when no cache is available (Worker-only mode)
   * @throws IllegalArgumentException when a key is null or blank
   * @throws NullPointerException     when the map or a loader is null
   */
  void refreshAll(Map<String, ? extends Supplier<?>> loaders, @Nullable RefreshPolicy policy);

  /**
   * Batch refresh with the local-only default.
   * Equivalent to {@code refreshAll(loaders, RefreshPolicy.defaults())}.
   *
   * @param loaders a map of key → value supplier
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
   * untouched. Null and blank elements in {@code cacheKeys} are skipped and duplicates collapsed.
   *
   * <pre>{@code
   * // Reload a batch in one query and broadcast REFRESH hints to peers
   * zeta.refreshAll(List.of("users:1", "users:2"), repo::findAllByKeys, RefreshPolicy.synced());
   * }</pre>
   *
   * @param cacheKeys the keys to refresh; null and blank elements are skipped
   * @param loader    the batch loader whose {@code reloadBatch} produces refreshed values
   * @param policy    the shared refresh options ({@code null} = {@link RefreshPolicy#defaults()})
   * @param <V>       the value type
   * @throws ZetaModeException    when no cache is available (Worker-only mode)
   * @throws NullPointerException when {@code cacheKeys} or {@code loader} is {@code null}
   */
  <V> void refreshAll(Collection<String> cacheKeys, BatchCacheLoader<String, V> loader, @Nullable RefreshPolicy policy);

  /**
   * Batch refresh through one {@link BatchCacheLoader}, local-only.
   * Equivalent to {@code refreshAll(cacheKeys, loader, RefreshPolicy.defaults())}.
   *
   * @param cacheKeys the keys to refresh; null and blank elements are skipped
   * @param loader    the batch loader whose {@code reloadBatch} produces refreshed values
   * @param <V>       the value type
   */
  default <V> void refreshAll(Collection<String> cacheKeys, BatchCacheLoader<String, V> loader) {
    refreshAll(cacheKeys, loader, RefreshPolicy.defaults());
  }

  /**
   * Batch refresh through each key's own pattern-registered loader — the batch form of
   * {@link #refresh(String, RefreshPolicy)}.
   *
   * <p>The shape a message handler or a binlog replay actually has: a list of keys and nothing else,
   * with the loader already bound by a {@code ZetaWarmConfigurer} pattern registration. Building one
   * closure per key just to fit
   * {@link #refreshAll(Map, RefreshPolicy)} is the work this overload removes, and looping
   * {@code refresh(key)} serially loses the fan-out.
   *
   * <p><b>All-or-nothing wiring validation.</b> Every key is validated and its pattern loader
   * resolved <em>before</em> any task is submitted; a key whose pattern declares no loader rejects
   * the whole call with {@link IllegalStateException}. A half-submitted batch would leave the caller
   * unable to tell which keys were refreshed. An <em>invalid</em> key (null or blank) is skipped
   * instead, exactly as in the other batch forms: it has no entry to renew, and a batch built from a
   * query result legitimately contains no-key rows.
   *
   * <p>Isolation and failure semantics are the other {@code refreshAll} forms': one failing key does
   * not abort the batch, the first failure is rethrown with the rest attached as suppressed, and the
   * batch runs on the refresh executor (a single key runs inline).
   *
   * @param cacheKeys the keys to refresh; null and blank elements are skipped
   * @param policy    the shared refresh options ({@code null} = {@link RefreshPolicy#defaults()})
   * @throws ZetaModeException     when no cache or policy registry is available
   * @throws IllegalStateException when any key's pattern declares no background loader
   * @throws NullPointerException  when {@code cacheKeys} is {@code null}
   */
  void refreshAll(Collection<String> cacheKeys, @Nullable RefreshPolicy policy);

  /**
   * Batch refresh through each key's pattern loader, local-only.
   * Equivalent to {@code refreshAll(cacheKeys, RefreshPolicy.defaults())}.
   *
   * @param cacheKeys the keys to refresh; null and blank elements are skipped
   * @throws IllegalStateException when any key's pattern declares no background loader
   */
  default void refreshAll(Collection<String> cacheKeys) {
    refreshAll(cacheKeys, RefreshPolicy.defaults());
  }

  /**
   * Whether this instance has app-side cache available.
   *
   * <p>
   * Returns {@code true} in App-only and Coexistence modes,
   * {@code false} in Worker-only mode. Callers can use this to guard
   * cache-dependent operations without catching {@link ZetaModeException}.
   *
   * @return {@code true} if cache-dependent APIs (get, put, invalidate, etc.) are
   *         usable
   */
  boolean isCacheAvailable();

  /**
   * Proactive async warming and renewal plane: non-blocking cold prewarming, async resident
   * renewal, keep-warm state queries, and read-only pattern policy inspection.
   *
   * <p>Every action on this view is asynchronous, local-only, respects
   * {@code zeta.local.warm.enabled} and the shared background budget, records no access, and reports
   * refusals or failures as {@link WarmOutcome} values rather than throwing — separating it cleanly
   * from synchronous {@link #refresh}. Registration remains startup-only through
   * {@link io.github.hyshmily.zeta.policy.ZetaWarmConfigurer}.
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
   * @throws ZetaModeException when no app-side cache or policy registry is available
   */
  Warm warm();

  /** Proactive async warming, renewal, and warming-policy view. */
  interface Warm {
    /**
     * Load a cold key through its pattern's registered loader and store it under the pattern's
     * declared lifetime, without blocking the caller.
     *
     * <p>The pattern's prewarm trigger is not consulted because the caller explicitly named the
     * key; the global warm switch ({@code zeta.local.warm.enabled}), loader presence, and residency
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
    CompletionStage<WarmOutcome> prewarm(String cacheKey, CacheLoader<String, ?> loader);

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
     * Load a cold key through a caller-supplied loader with an explicit hard lifetime (inheriting
     * the configured default soft window), without blocking the caller.
     *
     * @param cacheKey the business key to warm
     * @param loader   the background loader; receives the business key
     * @param hardTtl  the hard lifetime (at least 1 millisecond)
     * @return a stage completing with the terminal outcome
     * @throws IllegalArgumentException when {@code cacheKey} is null/blank or {@code hardTtl} is invalid
     * @throws NullPointerException     when {@code loader} or {@code hardTtl} is {@code null}
     */
    CompletionStage<WarmOutcome> prewarm(String cacheKey, CacheLoader<String, ?> loader, Duration hardTtl);

    /**
     * Key-free form of {@link #prewarm(String, CacheLoader, Duration)}. Equivalent to
     * {@code prewarm(cacheKey, CacheLoader.supplying(loader), hardTtl)}.
     *
     * @param cacheKey the business key to warm
     * @param loader   the background value supplier
     * @param hardTtl  the hard lifetime (at least 1 millisecond)
     * @return a stage completing with the terminal outcome
     * @throws IllegalArgumentException when {@code cacheKey} is null/blank or {@code hardTtl} is invalid
     * @throws NullPointerException     when {@code loader} or {@code hardTtl} is {@code null}
     */
    default CompletionStage<WarmOutcome> prewarm(String cacheKey, Supplier<?> loader, Duration hardTtl) {
      return prewarm(cacheKey, CacheLoader.supplying(loader), hardTtl);
    }

    /**
     * Load a cold key through a caller-supplied loader and store it under explicit durations,
     * without blocking the caller.
     *
     * @param cacheKey the business key to warm
     * @param loader   the background loader; receives the business key
     * @param hardTtl  the hard lifetime (at least 1 millisecond)
     * @param softTtl  the soft window, or {@code null} to disable it
     * @return a stage completing with the terminal outcome
     * @throws IllegalArgumentException when {@code cacheKey} is null/blank or a duration is invalid
     * @throws NullPointerException     when {@code loader} or {@code hardTtl} is {@code null}
     */
    CompletionStage<WarmOutcome> prewarm(
      String cacheKey,
      CacheLoader<String, ?> loader,
      Duration hardTtl,
      @Nullable Duration softTtl
    );

    /**
     * Key-free form of {@link #prewarm(String, CacheLoader, Duration, Duration)}. Equivalent to
     * {@code prewarm(cacheKey, CacheLoader.supplying(loader), hardTtl, softTtl)}.
     *
     * @param cacheKey the business key to warm
     * @param loader   the background value supplier
     * @param hardTtl  the hard lifetime (at least 1 millisecond)
     * @param softTtl  the soft window, or {@code null} to disable it
     * @return a stage completing with the terminal outcome
     * @throws IllegalArgumentException when {@code cacheKey} is null/blank or a duration is invalid
     * @throws NullPointerException     when {@code loader} or {@code hardTtl} is {@code null}
     */
    default CompletionStage<WarmOutcome> prewarm(
      String cacheKey,
      Supplier<?> loader,
      Duration hardTtl,
      @Nullable Duration softTtl
    ) {
      return prewarm(cacheKey, CacheLoader.supplying(loader), hardTtl, softTtl);
    }

    /**
     * Batch form of {@link #prewarm(String)} for startup warm-up or pre-promotion warming through
     * each key's registered pattern loader. Null and blank keys are skipped and duplicates are
     * coalesced in input order.
     *
     * @param cacheKeys the business keys to warm
     * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
     * @throws NullPointerException when {@code cacheKeys} is {@code null}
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
     * {@link Zeta#getAll} calls coalesce with the in-flight prewarm through SingleFlight. Null and
     * blank keys are skipped and duplicates are collapsed in first-seen order.
     *
     * <pre>{@code
     * zeta.warm().prewarmAll(flashSaleKeys, productRepo::findAllByKeys);
     * }</pre>
     *
     * @param cacheKeys the business keys to warm; null and blank elements are skipped
     * @param loader    the batch background loader
     * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
     * @throws NullPointerException when {@code cacheKeys} or {@code loader} is {@code null}
     */
    CompletionStage<Map<String, WarmOutcome>> prewarmAll(
      Collection<String> cacheKeys,
      BatchCacheLoader<String, ?> loader
    );

    /**
     * Batch cold prewarm through one {@link BatchCacheLoader} under an explicit hard lifetime
     * (inheriting the configured default soft window) — the batch counterpart of
     * {@link #prewarm(String, CacheLoader, Duration)}. The duration is validated upfront regardless
     * of whether warming is enabled or {@code cacheKeys} is empty.
     *
     * @param cacheKeys the business keys to warm; null and blank elements are skipped
     * @param loader    the batch background loader
     * @param hardTtl   the hard lifetime (at least 1 millisecond)
     * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
     * @throws IllegalArgumentException when {@code hardTtl} is invalid
     * @throws NullPointerException     when {@code cacheKeys}, {@code loader} or {@code hardTtl} is
     *                                  {@code null}
     */
    CompletionStage<Map<String, WarmOutcome>> prewarmAll(
      Collection<String> cacheKeys,
      BatchCacheLoader<String, ?> loader,
      Duration hardTtl
    );

    /**
     * Batch cold prewarm through one {@link BatchCacheLoader} under explicit lifetimes — the batch
     * counterpart of {@link #prewarm(String, CacheLoader, Duration, Duration)}. Both durations are
     * validated upfront regardless of whether warming is enabled or {@code cacheKeys} is empty.
     *
     * <pre>{@code
     * zeta.warm().prewarmAll(
     *     flashSaleKeys,
     *     productRepo::findAllByKeys,
     *     Duration.ofMinutes(10),
     *     Duration.ofMinutes(1)
     * );
     * }</pre>
     *
     * @param cacheKeys the business keys to warm; null and blank elements are skipped
     * @param loader    the batch background loader
     * @param hardTtl   the hard lifetime (at least 1 millisecond)
     * @param softTtl   the soft window, or {@code null} to disable it
     * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
     * @throws IllegalArgumentException when a duration is invalid
     * @throws NullPointerException     when {@code cacheKeys}, {@code loader} or {@code hardTtl} is
     *                                  {@code null}
     */
    CompletionStage<Map<String, WarmOutcome>> prewarmAll(
      Collection<String> cacheKeys,
      BatchCacheLoader<String, ?> loader,
      Duration hardTtl,
      @Nullable Duration softTtl
    );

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
    CompletionStage<WarmOutcome> renew(String cacheKey, CacheLoader<String, ?> loader);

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
     * absent keys without loading them.
     *
     * @param cacheKeys the business keys to renew
     * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
     * @throws NullPointerException when {@code cacheKeys} is {@code null}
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
     * key. Null and blank keys are skipped and duplicates are collapsed in first-seen order.
     *
     * <pre>{@code
     * zeta.warm().renewAll(flashSaleKeys, productRepo::findAllByKeys);
     * }</pre>
     *
     * @param cacheKeys the business keys to renew; null and blank elements are skipped
     * @param loader    the batch background loader
     * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
     * @throws NullPointerException when {@code cacheKeys} or {@code loader} is {@code null}
     */
    CompletionStage<Map<String, WarmOutcome>> renewAll(
      Collection<String> cacheKeys,
      BatchCacheLoader<String, ?> loader
    );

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
     * Whether the global warm switch ({@code zeta.local.warm.enabled}) is currently on.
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
   * Raw escape hatch over the single L1 table (Caffeine's
   * {@code Cache.policy()} pattern). The facade stops one step short of the
   * Caffeine handle on purpose: everything the data verbs do not cover —
   * eviction-policy introspection, bulk scans, diagnostic entry reads — goes
   * through this view instead of growing the verb surface.
   *
   * <p>Deletes, puts and loads that must respect version stamping, peer
   * broadcast or admission have no business here; use the data verbs.
   *
   * @return the raw-table view
   */
  Unsafe unsafe();

  /**
   * L1 statistics snapshot: request hit/miss counters, eviction count and
   * estimated size. In Worker-only mode throws {@link ZetaModeException}
   * (fail fast; a null return would manufacture NPEs at callers). Raw Caffeine
   * stats and size go through {@link #unsafe()}.
   */
  ZetaCacheStats stats();

  /**
   * Detection-observation view: local-TopK and cluster-lease heat queries. Feeds do not go through
   * this view — they go through {@link #tag(String, long, TagMode)}. In Worker-only
   * mode key heat queries throw {@link ZetaModeException} while {@code localTopKeys}
   * answers with an empty list.
   */
  Detector detector();

  /**
   * Raw access to the single L1 Caffeine table. The raw handle protects
   * nothing: the caller owns every guarantee {@link #raw()} says it skips.
   *
   * <p>Reading is unmodified — {@code getIfPresent} returns the live
   * {@link CacheEntry} wrapper (unwrap the value yourself; an entry past
   * its soft TTL still reads as present until a refresh lands). A write
   * skips version allocation, peer broadcast, admission and the decision
   * plane, so a raw write can diverge from peers until the entry's hard TTL
   * expires. Do not build a second caching layer on top.
   */
  interface Unsafe {
    /**
     * The live L1 table: business keys — exactly what the facade verbs were
     * given — and {@link CacheEntry} wrappers rather than user values.
     *
     * @return the live table (never {@code null})
     * @throws ZetaModeException when no cache is available (Worker-only mode)
     */
    Cache<String, CacheEntry> raw();

    /**
     * Companion to a raw removal or overwrite: mark the given keys' in-flight
     * loads superseded so a leader that began before the raw mutation does not
     * commit its pre-mutation value. Touches nothing else — no L1 effect, no
     * broadcast; in-flight loads still complete.
     * The data verbs wire the same forget into every removal; a raw mutation is
     * the one path that cannot.
     *
     * @param cacheKeys the keys whose dedup entries to drop (never {@code null})
     * @throws IllegalArgumentException when any key is null or blank
     * @throws ZetaModeException        when no cache is available (Worker-only mode)
     */
    void forgetDedup(String... cacheKeys);
  }

  /**
   * Detection-observation view: local-TopK and cluster-lease queries. This is a pure query
   * surface — feeds go through {@link #tag(String, long, TagMode)}, never through
   * this view.
   */
  interface Detector {
    /**
     * Check whether the local TopK currently tracks the key.
     *
     * @param cacheKey the key to inspect
     * @return {@code true} if the local detector holds the key
     * @throws ZetaModeException        when no cache is available (Worker-only mode)
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     */
    boolean isLocalHot(String cacheKey);

    /**
     * Check whether a valid Worker lease currently holds the key.
     *
     * @param cacheKey the key to inspect
     * @return {@code true} for a live cluster lease
     * @throws ZetaModeException        when no cache is available (Worker-only mode)
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     */
    boolean isClusterHot(String cacheKey);

    /**
     * Check whether either heat source holds the key.
     *
     * @param cacheKey the key to inspect
     * @return {@code true} for a live cluster lease or local TopK membership
     * @throws ZetaModeException        when no cache is available (Worker-only mode)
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
     * @throws ZetaModeException        when no cache is available (Worker-only mode)
     * @throws IllegalArgumentException when {@code cacheKey} is null or blank
     */
    @Nullable
    HeatLease clusterLease(String cacheKey);

    /**
     * Read-only snapshot of the top {@code limit} local hot keys, ordered by
     * frequency. A negative limit is rejected in every deployment mode, before
     * the detector lookup; {@code 0} returns an empty list.
     *
     * @param limit the maximum number of top keys to return; must not be negative
     * @return the top N snapshot, or an empty list if no detector is available
     * @throws IllegalArgumentException when {@code limit} is negative
     */
    List<Item> localTopKeys(int limit);
  }
}
