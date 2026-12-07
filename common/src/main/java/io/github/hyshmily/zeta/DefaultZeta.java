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

import static io.github.hyshmily.zeta.cache.CacheKeysPolicy.validKeys;

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.annotation.support.NamespaceKeys;
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.TransactionSupport;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.PutPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.exception.ZetaModeException;
import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.model.ZetaCacheStats;
import io.github.hyshmily.zeta.policy.NamespacePolicyRegistry;
import io.github.hyshmily.zeta.policy.ResolvedNamespacePolicy;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;
import org.springframework.util.Assert;

/**
 * Default implementation of the {@link Zeta} facade — the sole public API
 * entry point. Reads/writes/invalidations and value-only refreshes go to
 * {@link HotKeyCache}, and the administrative views
 * ({@link Zeta.DetectorAdmin detector()}, {@link Zeta.UnsafeAdmin unsafe()})
 * are projected from the same components. The facade adds only orchestration
 * that has no better home: argument validation, option normalization,
 * deployment-mode gating, the bulk-refresh fan-out, and the projections
 * themselves.
 *
 * <p>
 * A {@code null} options argument selects the same policy as the verb's
 * no-options overload; a loader's {@code isCacheable} decision travels as an
 * explicit admission predicate, so a caller can never override it per call.
 *
 * <p>
 * <b>Thread safety:</b> All public methods are thread-safe. The underlying
 * collaborators are thread-safe by contract; the facade keeps no per-call
 * mutable state, only the shared stateless views and the injected bulk-refresh
 * executor.
 */
public class DefaultZeta implements Zeta {

  /** Label used when the facade runs without an app-side cache. */
  private static final String WORKER_ONLY_MODE = "Worker-only mode (no app-side cache)";

  /** Core cache engine. {@code null} in Worker-only deployments. */
  private final @Nullable HotKeyCache hotKeyCache;
  /** App-side TopK sketch (read side). {@code null} when the detector is not wired. */
  private final @Nullable TopK appTopK;

  /** Shared administrative views; all are stateless projections. */
  private final Zeta.WarmPolicies warmPoliciesView = new WarmPoliciesView();
  private final Zeta.DetectorAdmin detectorAdmin = new DetectorView();
  private final Zeta.UnsafeAdmin unsafeAdmin = new UnsafeView();

  /**
   * Executor for fan-out bulk operations ({@link #refreshAll}). Wired from the
   * dedicated refresh pool ({@code hotKeyExecutor}) by the auto-configuration;
   * when absent (direct construction, mostly tests) the bulk path falls back to
   * the common pool. The pool is shared and never shut down here.
   */
  private final @Nullable Executor refreshExecutor;

  private final @Nullable NamespacePolicyRegistry policies;
  private final @Nullable NamespaceKeys namespaceKeys;
  private final @Nullable HeatView heatView;

  /**
   * Creates the facade with the plan-time namespace format registry.
   *
   * @param hotKeyCache     the cache engine, or {@code null} in Worker-only mode
   * @param appTopK         the app-side detector, or {@code null} when not wired
   * @param refreshExecutor the dedicated bulk-refresh pool, or {@code null}
   * @param policies        the warming policy registry, or {@code null}
   * @param namespaceKeys   the plan-time key-format registry, or {@code null}
   * @param heatView        the heat query, or {@code null}
   */
  @Internal
  public DefaultZeta(
    @Nullable HotKeyCache hotKeyCache,
    @Nullable TopK appTopK,
    @Nullable Executor refreshExecutor,
    @Nullable NamespacePolicyRegistry policies,
    @Nullable NamespaceKeys namespaceKeys,
    @Nullable HeatView heatView
  ) {
    this.appTopK = appTopK;
    this.hotKeyCache = hotKeyCache;
    this.refreshExecutor = refreshExecutor;
    this.policies = policies;
    this.namespaceKeys = namespaceKeys;
    this.heatView = heatView;
  }

  /**
   * Returns the warming-policy view over the namespace registry.
   *
   * @return the warming policy view
   * @throws ZetaModeException when no app-side cache/policy registry is available
   */
  @Override
  public Zeta.WarmPolicies warmPolicies() {
    if (policies == null || hotKeyCache == null) {
      throw new ZetaModeException("warmPolicies", WORKER_ONLY_MODE, "an app-side cache");
    }
    return warmPoliciesView;
  }

  @Override
  public void tag(String cacheKey, long count, TagMode mode) {
    requireKey(cacheKey);
    Assert.isTrue(count > 0, () -> "count must be positive, but got: " + count);
    Objects.requireNonNull(mode, "mode must not be null");
    HotKeyCache cache = requireAppCache("tag");
    if (mode == TagMode.SILENT) {
      return;
    }
    cache.recordAccess(cacheKey, count, mode);
  }

  @Override
  public void tagAll(Collection<String> cacheKeys, TagMode mode) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    Objects.requireNonNull(mode, "mode must not be null");
    HotKeyCache cache = requireAppCache("tagAll");
    if (cacheKeys.isEmpty()) {
      return;
    }
    // One pass, one ordered map: merge duplicates and validate in the same walk, then record.
    Map<String, Long> counts = new LinkedHashMap<>(CollectionSizing.capacity(cacheKeys.size()));
    for (String cacheKey : cacheKeys) {
      requireKey(cacheKey);
      counts.merge(cacheKey, 1L, Long::sum);
    }
    if (mode == TagMode.SILENT) {
      return;
    }
    cache.recordAccess(counts, mode);
  }

  @Override
  public void tagAll(Map<String, Long> keyCounts, TagMode mode) {
    Objects.requireNonNull(keyCounts, "keyCounts must not be null");
    Objects.requireNonNull(mode, "mode must not be null");
    HotKeyCache cache = requireAppCache("tagAll");
    if (keyCounts.isEmpty()) {
      return;
    }
    // Snapshot while validating: prevents concurrent caller mutation from
    // injecting unchecked keys or non-positive counts into the engine.
    Map<String, Long> snapshot = new LinkedHashMap<>(CollectionSizing.capacity(keyCounts.size()));
    for (Map.Entry<String, Long> entry : keyCounts.entrySet()) {
      String key = entry.getKey();
      Long count = entry.getValue();
      requireKey(key);
      Objects.requireNonNull(count, "count must not be null");
      Assert.isTrue(count > 0, () -> "count must be positive for key '" + key + "', but got: " + count);
      snapshot.put(key, count);
    }
    if (mode == TagMode.SILENT) {
      return;
    }
    cache.recordAccess(snapshot, mode);
  }

  @Override
  public <V> @Nullable V get(String cacheKey, CacheLoader<String, V> loader, @Nullable GetPolicy options) {
    return requireAppCache("get", cacheKey, loader, "loader")
      .get(cacheKey, loader, orDefault(options, GetPolicy.defaults()));
  }

  @Override
  public <V> @Nullable V get(String cacheKey, Supplier<V> reader, @Nullable GetPolicy options) {
    return requireAppCache("get", cacheKey, reader, "reader")
      .get(cacheKey, reader, orDefault(options, GetPolicy.defaults()));
  }

  @Override
  public <T> @Nullable T peek(String cacheKey) {
    return requireAppCache("peek", cacheKey).peek(cacheKey);
  }

  @Override
  public void put(String cacheKey, Object value, @Nullable PutPolicy options) {
    requireKey(cacheKey);
    // Null is never cached: a null put is a caller error.
    Objects.requireNonNull(value, "value must not be null: put(key, null) is rejected (null is never cached)");
    PutPolicy opts = orDefault(options, PutPolicy.defaults());
    ResolvedTtls ttls = ResolvedTtls.of(opts);
    HotKeyCache cache = requireAppCache("put");
    if (opts.sync()) {
      cache.putThrough(cacheKey, value, ttls.hardMs(), ttls.softMs());
    } else {
      cache.putLocal(cacheKey, value, ttls.hardMs(), ttls.softMs());
    }
  }

  @Override
  public void putAll(Map<String, ?> entries, @Nullable PutPolicy options) {
    Objects.requireNonNull(entries, "entries must not be null");
    PutPolicy opts = orDefault(options, PutPolicy.defaults());
    ResolvedTtls ttls = ResolvedTtls.of(opts);
    // The mode check precedes the empty short-circuit: Worker-only deployments throw for every
    // data-plane call, even one that carries no entries.
    HotKeyCache cache = requireAppCache("putAll");
    if (entries.isEmpty()) {
      return;
    }
    // Writes are caller intent: reject the whole batch before any key lands.
    // Unlike the read/invalidate collection methods, dropping an invalid element
    // would silently leave a batch half-applied. Copy while validating: the
    // engine must receive exactly the checked rows, even if the caller mutates
    // a concurrent map after this call starts.
    // Capacity for size entries at the default 0.75 load factor: `size` alone
    // would resize mid-put.
    Map<String, Object> batch = new LinkedHashMap<>(CollectionSizing.capacity(entries.size()));
    for (Map.Entry<String, ?> entry : entries.entrySet()) {
      String key = entry.getKey();
      Object value = entry.getValue();
      requireKey(key);
      Objects.requireNonNull(value, "value must not be null: putAll rejects a null value (null is never cached)");
      batch.put(key, value);
    }
    cache.putAll(batch, ttls.hardMs(), ttls.softMs(), opts.sync());
  }

  @Override
  public void invalidate(String cacheKey, @Nullable InvalidatePolicy options) {
    requireAppCache("invalidate", cacheKey).invalidate(cacheKey, orDefault(options, InvalidatePolicy.defaults()));
  }

  @Override
  public void invalidate(Collection<String> cacheKeys, @Nullable InvalidatePolicy options) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    InvalidatePolicy opts = orDefault(options, InvalidatePolicy.defaults());
    HotKeyCache cache = requireAppCache("invalidate");
    // An invalid key has no local or peer copy to invalidate. Dropped here —
    // the only gate — so the engine's batch paths assume valid keys.
    List<String> keys = validKeys(cacheKeys);
    if (!keys.isEmpty()) {
      cache.invalidate(keys, opts);
    }
  }

  @Override
  public void clearAll(@Nullable InvalidatePolicy options) {
    InvalidatePolicy opts = orDefault(options, InvalidatePolicy.defaults());
    requireAppCache("clearAll").clear(opts);
  }

  @Override
  public void clearPrefix(String prefix, @Nullable InvalidatePolicy options) {
    Assert.hasText(prefix, "prefix must not be blank");
    InvalidatePolicy opts = orDefault(options, InvalidatePolicy.defaults());
    requireAppCache("clearPrefix").clearPrefix(prefix, opts);
  }

  @Override
  public void clearNamespace(String cache, @Nullable InvalidatePolicy options) {
    Assert.hasText(cache, "cache must not be blank");
    String prefix =
      namespaceKeys == null ? CacheKeysPolicy.namespacePrefix(cache) : namespaceKeys.physicalPrefixOf(cache);
    clearPrefix(prefix, options);
  }

  @Override
  public <V> Map<String, V> getAll(
    Collection<String> cacheKeys,
    Function<? super String, ? extends V> reader,
    @Nullable GetPolicy options
  ) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    Objects.requireNonNull(reader, "reader must not be null");
    GetPolicy opts = orDefault(options, GetPolicy.defaults());
    // The batch contract resolves the TTL overrides once for the whole batch;
    // doing it here validates them even for an empty collection and keeps the
    // engine from evaluating the caller's suppliers a second time. The loader-thread requirement
    // travels with the rebuild: dropping it would silently move a caller-affine reader onto the
    // load executor.
    ResolvedTtls ttls = ResolvedTtls.of(opts);
    GetPolicy batch =
      opts == GetPolicy.defaults()
        ? opts
        : GetPolicy.create(ttls.hardMs(), ttls.softMs(), opts.report(), opts.stalePolicy(), opts.callerRunsLoader());
    HotKeyCache cache = requireAppCache("getAll");
    // An invalid key cannot be a map key and is a miss by definition: dropped
    // here, so the engine's batch read assumes valid keys.
    return cache.get(validKeys(cacheKeys), reader, batch);
  }

  @Override
  public <V> void refresh(String cacheKey, Supplier<V> reader, boolean sync) {
    // Bump-before-load ordering lives in HotKeyCache#refresh: a concurrent
    // synced put during the load holds the newer version and the stale apply
    // is skipped instead of regressing it.
    requireAppCache("refresh", cacheKey, reader, "reader").refresh(cacheKey, reader, sync);
  }

  @Override
  public <V> void refresh(String cacheKey, CacheLoader<String, V> loader, boolean sync) {
    requireAppCache("refresh", cacheKey, loader, "loader").refresh(cacheKey, loader, sync);
  }

  @Override
  @SuppressWarnings("all")
  public void refreshAll(Map<String, ? extends Supplier<?>> loaders, boolean sync) {
    Objects.requireNonNull(loaders, "loaders must not be null");
    // The mode check precedes the empty short-circuit: Worker-only deployments throw for every
    // data-plane call, even one that carries no loaders.
    HotKeyCache cache = requireAppCache("refreshAll");
    if (loaders.isEmpty()) {
      return;
    }
    // Validate and snapshot every entry before submitting anything: argument errors are caller
    // errors, not per-key loader failures. The snapshot also closes the race where a concurrent
    // map insertion between validation and submission could bypass the checks.
    List<Map.Entry<String, ? extends Supplier<?>>> validated = new ArrayList<>(loaders.size());
    for (Map.Entry<String, ? extends Supplier<?>> entry : loaders.entrySet()) {
      String key = entry.getKey();
      Supplier<?> loader = entry.getValue();
      requireKey(key);
      Objects.requireNonNull(loader, "loader must not be null");
      validated.add(Map.entry(key, loader));
    }
    // One entry: run on the calling thread. A fan-out task would add a queue
    // allocation, a thread switch and a future to wait on for no parallelism.
    if (validated.size() == 1) {
      Map.Entry<String, ? extends Supplier<?>> single = validated.get(0);
      try {
        cache.refresh(single.getKey(), single.getValue(), sync);
      } catch (Throwable failure) {
        rethrow(failure);
      }
      return;
    }
    // The fan-out threads carry no transaction context; defer the whole batch to afterCommit so a
    // rollback cannot publish or broadcast values the transaction never committed. Outside a
    // transaction this runs inline, and the afterCommit-depth guard keeps the per-key refresh from
    // deferring a second time.
    TransactionSupport.run(false, () -> refreshAllFanOut(cache, validated, sync));
  }

  /**
   * Fans one validated refresh batch out on the refresh executor and rethrows the first failure
   * after joining every accepted task.
   *
   * @param cache     the L1 engine
   * @param validated the validated key-to-loader snapshot
   * @param sync      {@code true} to broadcast each refreshed value
   */
  private void refreshAllFanOut(HotKeyCache cache, List<Map.Entry<String, ? extends Supplier<?>>> validated, boolean sync) {
    // Independent per key: fan out so one slow loader cannot head-block the rest, and rethrow
    // the first failure after the fan-out settles. The injected refresh pool keeps this off the
    // JVM-global common pool; its admission policy owns back-pressure.
    Executor executor = refreshExecutor != null ? refreshExecutor : ForkJoinPool.commonPool();
    List<CompletableFuture<Void>> futures = new ArrayList<>(validated.size());
    Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
    try {
      for (Map.Entry<String, ? extends Supplier<?>> entry : validated) {
        try {
          futures.add(
            CompletableFuture.runAsync(
              () -> {
                try {
                  cache.refresh(entry.getKey(), entry.getValue(), sync);
                } catch (Throwable ex) {
                  // Throwable, not RuntimeException: an Error escaping the task
                  // would complete the future exceptionally and every other key's
                  // failure would be lost. Restore an interrupt a sneaky-throwing
                  // supplier consumed so the pool thread keeps its signal.
                  if (ex instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                  }
                  failures.add(ex);
                }
              },
              executor
            )
          );
        } catch (RejectedExecutionException rejection) {
          // The pool is saturated or shut down: record the admission failure and stop
          // submitting, or one saturation event becomes a rejection storm.
          failures.add(rejection);
          break;
        } catch (RuntimeException submission) {
          // Any other submission failure is an admission failure for THIS key only.
          failures.add(submission);
        } catch (Throwable fatalSubmission) {
          // An Error can leave the executor unusable: record it, stop submitting, and let the
          // finally join the tasks this call already accepted.
          failures.add(fatalSubmission);
          break;
        }
      }
    } finally {
      // The finally keeps a submission failure from abandoning the tasks already handed to the
      // pool. Every task catches Throwable, so no future can complete exceptionally and a plain
      // join loop waits exactly as long as allOf without the array copy.
      for (CompletableFuture<Void> future : futures) {
        future.join();
      }
    }
    // All tasks have settled, so the queue is quiescent: poll the first and build
    // the identity set only when a second failure actually needs it.
    Throwable first = failures.poll();
    if (first == null) {
      return;
    }
    if (!failures.isEmpty()) {
      Set<Throwable> attached = Collections.newSetFromMap(new IdentityHashMap<>());
      attached.add(first);
      for (Throwable next : failures) {
        if (attached.add(next)) {
          attachSuppressed(first, next);
        }
      }
    }
    rethrow(first);
  }

  /**
   * Rethrows a collected failure: unchecked throwables keep their identity, a
   * checked throwable from a sneaky-throwing supplier is wrapped rather than
   * cast, or the cast itself would mask the real failure.
   *
   * @param failure the failure to rethrow
   */
  private static void rethrow(Throwable failure) {
    if (failure instanceof RuntimeException runtime) {
      throw runtime;
    }
    if (failure instanceof Error error) {
      throw error;
    }
    throw new CompletionException(failure);
  }

  /**
   * Attaches a secondary failure without letting the diagnostic replace the
   * primary one. {@link Throwable#addSuppressed} allocates, so an exhausted heap
   * can fail the attachment after the real failure has already been collected.
   */
  private static void attachSuppressed(Throwable primary, Throwable secondary) {
    try {
      primary.addSuppressed(secondary);
    } catch (RuntimeException | Error ignored) {
      // Best-effort diagnostics: the primary failure is what the caller must see.
    }
  }

  @Override
  public boolean isCacheAvailable() {
    // Cache presence is the whole availability contract: the cache owns a
    // detector by construction, while the facade's detector field feeds only
    // detector().
    return hotKeyCache != null;
  }

  @Override
  public Zeta.DetectorAdmin detector() {
    return detectorAdmin;
  }

  @Override
  public Zeta.UnsafeAdmin unsafe() {
    return unsafeAdmin;
  }

  @Override
  public ZetaCacheStats stats() {
    return requireAppCache("stats").stats();
  }

  private HotKeyCache requireAppCache(String operation) {
    if (hotKeyCache == null) {
      throw new ZetaModeException(operation, WORKER_ONLY_MODE, "App-mode cache");
    }
    return hotKeyCache;
  }

  private HotKeyCache requireAppCache(String operation, String cacheKey) {
    requireKey(cacheKey);
    return requireAppCache(operation);
  }

  private HotKeyCache requireAppCache(String operation, String cacheKey, Object source, String sourceName) {
    requireKey(cacheKey);
    Objects.requireNonNull(source, sourceName + " must not be null");
    return requireAppCache(operation);
  }

  /**
   * The facade's single-key contract: every public data-plane method rejects a
   * null/blank key here, and the engine below assumes validity instead of
   * re-checking it. The batch read and invalidate paths filter elements through
   * {@link io.github.hyshmily.zeta.cache.CacheKeysPolicy#validKeys validKeys}
   * instead, because a batch built from a query result legitimately contains
   * no-key rows; a raw dedup mutation validates every element with this method.
   *
   * @param key the key to validate
   */
  private static void requireKey(@Nullable String key) {
    Assert.hasText(key, "cacheKey must not be null or blank");
  }

  private static <T> T orDefault(@Nullable T value, T fallback) {
    return value == null ? fallback : value;
  }

  /**
   * Static TTL values resolved exactly once per call, with the shared encodability guard.
   */
  private record ResolvedTtls(long hardMs, long softMs) {
    /** The all-default resolution: no TTL override on either axis. */
    static final ResolvedTtls DEFAULT = new ResolvedTtls(0L, 0L);

    static ResolvedTtls of(PutPolicy options) {
      if (options == PutPolicy.defaults() || options == PutPolicy.synced()) {
        return DEFAULT;
      }
      return of(options.hardTtlMs().getAsLong(), options.softTtlMs().getAsLong());
    }

    static ResolvedTtls of(GetPolicy options) {
      return options == GetPolicy.defaults()
        ? DEFAULT
        : of(options.hardTtlMs().getAsLong(), options.softTtlMs().getAsLong());
    }

    private static ResolvedTtls of(long hardMs, long softMs) {
      CacheEntry.requireDeclaredTtl(hardMs, "hardTtlMs");
      CacheEntry.requireDeclaredTtl(softMs, "softTtlMs");
      return new ResolvedTtls(hardMs, softMs);
    }
  }

  /**
   * Raw-table escape-hatch view. A dedicated projection (not the facade) so
   * callers cannot cast through to the full facade — the same pattern as
   * {@link DetectorView}.
   */
  private final class UnsafeView implements Zeta.UnsafeAdmin {

    @Override
    public Cache<String, CacheEntry> raw() {
      return requireAppCache("raw").table();
    }

    @Override
    public void forgetDedup(String... cacheKeys) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      // Snapshot the caller's varargs array so an element cannot be swapped
      // between validation and the engine's loop.
      String[] keys = cacheKeys.clone();
      // Fail-fast per element, as on every single-key verb: the engine's dedup
      // loop assumes valid keys.
      for (String cacheKey : keys) {
        requireKey(cacheKey);
      }
      HotKeyCache cache = requireAppCache("forgetDedup");
      if (keys.length > 0) {
        cache.forgetDedup(keys);
      }
    }
  }

  /**
   * Detection-observation view over the facade's detector and cache.
   * Non-static inner class for direct access to the facade's guards and
   * collaborators.
   */
  private final class DetectorView implements Zeta.DetectorAdmin {

    @Override
    public boolean isLocalHotKey(String cacheKey) {
      return queryHeat("isLocalHotKey", cacheKey, HeatView::isLocalHot);
    }

    @Override
    public boolean isClusterHotKey(String cacheKey) {
      return queryHeat("isClusterHotKey", cacheKey, HeatView::isClusterHot);
    }

    @Override
    public boolean isHotKey(String cacheKey) {
      return queryHeat("isHotKey", cacheKey, HeatView::isHot);
    }

    @Override
    public @Nullable HeatLease clusterLease(String cacheKey) {
      HeatView view = requireHeatView("clusterLease", cacheKey);
      return view != null ? view.clusterLease(cacheKey) : null;
    }

    @Override
    public List<Item> localTopKeys(int limit) {
      // Validate before the detector check: App and Worker-only modes must
      // reject the same arguments.
      Assert.isTrue(limit >= 0, () -> "limit must be non-negative, but got: " + limit);
      return limit == 0 || appTopK == null ? List.of() : appTopK.listTopN(limit);
    }

    private @Nullable HeatView requireHeatView(String operation, String cacheKey) {
      requireAppCache(operation, cacheKey);
      return heatView;
    }

    private boolean queryHeat(String operation, String cacheKey, BiPredicate<HeatView, String> predicate) {
      HeatView view = requireHeatView(operation, cacheKey);
      return view != null && predicate.test(view, cacheKey);
    }
  }

  /** Read-only warming policy view over the namespace registry. */
  private final class WarmPoliciesView implements Zeta.WarmPolicies {

    /**
     * Resolves the effective policy for a physical key.
     *
     * @param cacheKey the physical key
     * @return the resolved policy
     * @throws ZetaModeException when no app-side cache is available
     */
    @Override
    public ResolvedNamespacePolicy resolve(String cacheKey) {
      requireAppCache("resolve", cacheKey);
      NamespacePolicyRegistry registry = Objects.requireNonNull(
        policies,
        "warmPolicies() is only exposed when the namespace policy registry is wired"
      );
      return registry.resolve(cacheKey);
    }
  }
}
