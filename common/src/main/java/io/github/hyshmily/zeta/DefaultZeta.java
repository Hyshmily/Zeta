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

import static io.github.hyshmily.zeta.cache.CacheKeysPolicy.distinctValidKeys;
import static io.github.hyshmily.zeta.cache.CacheKeysPolicy.requireValidKey;
import static io.github.hyshmily.zeta.cache.CacheKeysPolicy.requireValidPrefix;

import io.github.hyshmily.zeta.cache.BatchFailures;
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.TransactionSupport;
import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.heat.TopKey;
import io.github.hyshmily.zeta.heat.WarmGate;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.policy.ResolvedKeyPolicy;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;
import org.springframework.util.Assert;

/**
 * Default implementation of the {@link Zeta} facade over a non-null {@link HotKeyCache} and
 * {@link KeyPolicyStore} — the sole public API entry point. Reads/writes/invalidations and
 * value-only refreshes go to {@link HotKeyCache}, and the sub-plane views
 * ({@link Zeta.Warm warm()}, {@link Zeta.Detector detector()}, {@link Zeta.Unsafe unsafe()}) are
 * projected from the same components. The facade adds only orchestration that has no better home:
 * argument validation, option normalization, the bulk-refresh fan-out, the pattern-backed
 * read/refresh grouping, and the projections themselves.
 *
 * <p>
 * A {@code null} options argument selects the same policy as the verb's
 * no-options overload; a loader's {@code isCacheable} decision travels as an
 * explicit admission predicate, so a caller can never override it per call.
 *
 * <p>
 * <b>Batch boundary.</b> Every collection-shaped verb validates all elements up front
 * (all-or-nothing {@link IllegalArgumentException} on any null or blank key) and collapses
 * duplicates once at the boundary via {@code distinctValidKeys}. Pattern-backed
 * batch reads and refreshes group keys by identical {@link BatchCacheLoader} instance (identity, not
 * equality) so one batch call serves every key sharing a loader.
 *
 * <p>
 * <b>Thread safety:</b> All public methods are thread-safe. The underlying
 * collaborators are thread-safe by contract; the facade keeps no per-call
 * mutable state, only the shared stateless views and the injected bulk-refresh
 * executor.
 */
@Internal
public class DefaultZeta implements Zeta {

  /** App-side TopK sketch (read side). {@code null} when the detector is not wired. */
  private final @Nullable TopK appTopK;
  /** Live cluster-lease / local heat query. {@code null} when no Worker plane is wired. */
  private final @Nullable HeatView heatView;
  /**
   * Executor for fan-out bulk operations ({@link #refreshAll}). Wired from the
   * dedicated refresh pool ({@code zetaRefreshExecutor}) by the auto-configuration;
   * when absent (direct construction, mostly tests) the bulk path falls back to
   * the common pool. The pool is shared and never shut down here.
   */
  private final @Nullable Executor refreshExecutor;
  /** Core cache engine; the facade is only built when an app-side cache exists. */
  private final HotKeyCache hotKeyCache;
  /** Resolved key-policy store: pattern TTL contracts and background loaders. */
  private final KeyPolicyStore policies;

  /** Shared sub-plane views; all are stateless projections. */
  private final Zeta.Warm warmView;
  private final Zeta.Async asyncView = new AsyncView();
  private final Zeta.Unsafe unsafeView = new UnsafeView();
  private final Zeta.Detector detectorView = new DetectorView();

  /**
   * Creates the facade over the required cache engine and policy store.
   *
   * @param hotKeyCache     the cache engine (never {@code null})
   * @param appTopK         the app-side detector, or {@code null} when not wired
   * @param refreshExecutor the dedicated bulk-refresh pool, or {@code null}
   * @param policies        the key policy store (never {@code null})
   * @param heatView        the heat query, or {@code null}
   * @throws NullPointerException when {@code hotKeyCache} or {@code policies} is {@code null}
   */
  public DefaultZeta(
    HotKeyCache hotKeyCache,
    @Nullable TopK appTopK,
    @Nullable Executor refreshExecutor,
    KeyPolicyStore policies,
    @Nullable HeatView heatView
  ) {
    this.hotKeyCache = Objects.requireNonNull(hotKeyCache, "hotKeyCache must not be null");
    this.policies = Objects.requireNonNull(policies, "policies must not be null");
    this.appTopK = appTopK;
    this.refreshExecutor = refreshExecutor;
    this.heatView = heatView;
    this.warmView = new WarmView(hotKeyCache, policies);
  }

  /**
   * Returns the warming-policy view over the cache engine and policy store.
   *
   * @return the warming policy view
   */
  @Override
  public Zeta.Async async() {
    return asyncView;
  }

  @Override
  public Zeta.Warm warm() {
    return warmView;
  }

  @Override
  public <V> @Nullable V peek(String cacheKey) {
    requireValidKey(cacheKey);
    return hotKeyCache.peek(cacheKey);
  }

  @Override
  public <V> @Nullable V peek(String cacheKey, Class<V> type) {
    requireValidKey(cacheKey);
    Objects.requireNonNull(type, "type must not be null");
    return hotKeyCache.peek(cacheKey, type);
  }

  @Override
  public @Nullable EntryView peekEntry(String cacheKey) {
    requireValidKey(cacheKey);
    return hotKeyCache.peekEntry(cacheKey);
  }

  @Override
  public <V> Map<String, V> peekAll(Collection<String> cacheKeys) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    return hotKeyCache.peekAll(distinctValidKeys(cacheKeys));
  }

  @Override
  public <V> Map<String, V> peekAll(Collection<String> cacheKeys, Class<V> type) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    Objects.requireNonNull(type, "type must not be null");
    return hotKeyCache.peekAll(distinctValidKeys(cacheKeys), type);
  }

  @Override
  public Map<String, EntryView> peekAllEntries(Collection<String> cacheKeys) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    return hotKeyCache.peekAllEntries(distinctValidKeys(cacheKeys));
  }

  @Override
  public <V> @Nullable V getIfPresent(String cacheKey) {
    requireValidKey(cacheKey);
    return hotKeyCache.getIfPresent(cacheKey, true);
  }

  @Override
  public <V> @Nullable V getIfPresent(String cacheKey, Class<V> type) {
    requireValidKey(cacheKey);
    Objects.requireNonNull(type, "type must not be null");
    Object value = hotKeyCache.getIfPresent(cacheKey, true);
    return value == null ? null : type.cast(value);
  }

  @Override
  public <V> Map<String, V> getAllPresent(Collection<String> cacheKeys) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    return hotKeyCache.getAllPresent(distinctValidKeys(cacheKeys), true);
  }

  @Override
  public <V> Map<String, V> getAllPresent(Collection<String> cacheKeys, Class<V> type) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    Objects.requireNonNull(type, "type must not be null");
    return castMap(hotKeyCache.getAllPresent(distinctValidKeys(cacheKeys), true), type);
  }

  @Override
  public <V> @Nullable V get(String cacheKey, CacheLoader<V> loader, @Nullable GetPolicy options) {
    requireValidKey(cacheKey);
    Objects.requireNonNull(loader, "loader must not be null");
    return hotKeyCache.get(cacheKey, loader, orDefault(options, GetPolicy.defaults()));
  }

  @Override
  public <V> @Nullable V get(String cacheKey, Supplier<V> reader, @Nullable GetPolicy options) {
    requireValidKey(cacheKey);
    Objects.requireNonNull(reader, "reader must not be null");
    return hotKeyCache.get(cacheKey, reader, orDefault(options, GetPolicy.defaults()));
  }

  @Override
  public <V> @Nullable V get(String cacheKey, Class<V> type, @Nullable GetPolicy options) {
    requireValidKey(cacheKey);
    Objects.requireNonNull(type, "type must not be null");
    GetPolicy opts = orDefault(options, GetPolicy.defaults());
    // A fresh hit needs no loader; the pattern is resolved only when the full read path runs
    // (design decisions: pattern-backed get).
    Object value = hotKeyCache.getIfFresh(cacheKey, opts.report());
    if (value == null) {
      value = hotKeyCache.get(cacheKey, requireBackgroundLoader(cacheKey, policies.resolve(cacheKey)), opts);
    }
    return value == null ? null : type.cast(value);
  }

  @Override
  public <V> Map<String, V> getAll(
    Collection<String> cacheKeys,
    BatchCacheLoader<V> loader,
    @Nullable GetPolicy options
  ) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    Objects.requireNonNull(loader, "loader must not be null");
    // Validate every element (all-or-nothing) and collapse duplicates once at the boundary so the
    // engine assumes validated, distinct keys.
    return hotKeyCache.getAll(distinctValidKeys(cacheKeys), loader, orDefault(options, GetPolicy.defaults()));
  }

  @Override
  public <V> Map<String, V> getAll(Collection<String> cacheKeys, Class<V> type, @Nullable GetPolicy options) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    Objects.requireNonNull(type, "type must not be null");
    GetPolicy opts = orDefault(options, GetPolicy.defaults());
    List<String> keys = distinctValidKeys(cacheKeys);
    if (keys.isEmpty()) {
      return Map.of();
    }

    // Resolve every key before loading any key: all-or-nothing wiring validation, and identical
    // BatchCacheLoader instances are grouped by identity so one batch call serves their keys.
    BatchBuckets batches = null;
    Map<String, CacheLoader<Object>> singleLoaders = null;
    for (String key : keys) {
      ResolvedKeyPolicy resolved = policies.resolve(key);
      BatchCacheLoader<Object> batch = resolved.batchLoader();
      if (batch != null) {
        if (batches == null) {
          batches = new BatchBuckets();
        }
        batches.add(batch, key);
      } else {
        CacheLoader<Object> single = requireBackgroundLoader(key, resolved);
        if (singleLoaders == null) {
          singleLoaders = new LinkedHashMap<>();
        }
        singleLoaders.put(key, single);
      }
    }

    if (batches != null && batches.order.size() == 1 && singleLoaders == null) {
      BatchGroup only = batches.order.get(0);
      return castMap(hotKeyCache.getAll(only.keys(), only.loader(), opts), type);
    }

    Map<String, V> loaded = new HashMap<>(CollectionSizing.capacity(keys.size()));
    BatchFailures failures = null;
    if (batches != null) {
      for (BatchGroup group : batches.order) {
        try {
          Map<String, Object> values = hotKeyCache.getAll(group.keys(), group.loader(), opts);
          values.forEach((k, v) -> loaded.put(k, type.cast(v)));
        } catch (Throwable failure) {
          failures = recordFailure(failures, failure);
        }
      }
    }

    if (singleLoaders != null) {
      for (Map.Entry<String, CacheLoader<Object>> entry : singleLoaders.entrySet()) {
        String key = entry.getKey();
        try {
          Object value = hotKeyCache.get(key, entry.getValue(), opts);
          if (value != null) {
            loaded.put(key, type.cast(value));
          }
        } catch (Throwable failure) {
          failures = recordFailure(failures, failure);
        }
      }
    }

    if (failures != null) {
      failures.rethrow();
    }
    if (loaded.isEmpty()) {
      return Map.of();
    }

    // Re-order by the caller's input key order: batch groups complete out of order, but the
    // returned map must stay insertion-ordered by the requested keys.
    Map<String, V> ordered = new LinkedHashMap<>(CollectionSizing.capacity(loaded.size()));
    for (String key : keys) {
      V value = loaded.get(key);
      if (value != null) {
        ordered.put(key, value);
      }
    }
    return ordered;
  }

  @Override
  public void put(String cacheKey, Object value, @Nullable PutPolicy options) {
    requireValidKey(cacheKey);
    // Null is never cached: a null put is a caller error.
    Objects.requireNonNull(value, "value must not be null: put(key, null) is rejected (null is never cached)");
    PutPolicy opts = orDefault(options, PutPolicy.defaults());
    hotKeyCache.put(cacheKey, value, opts.hardTtlMs(), opts.softTtlMs(), opts.isSync(), opts.isImmediate());
  }

  @Override
  public void putAll(Map<String, ?> entries, @Nullable PutPolicy options) {
    Objects.requireNonNull(entries, "entries must not be null");
    PutPolicy opts = orDefault(options, PutPolicy.defaults());
    if (entries.isEmpty()) {
      return;
    }
    // Writes are caller intent: reject the whole batch before any key lands, and copy while
    // validating so the engine receives exactly the checked rows even if the caller mutates a
    // concurrent map after this call starts.
    Map<String, Object> batch = new LinkedHashMap<>(CollectionSizing.capacity(entries.size()));
    for (Map.Entry<String, ?> entry : entries.entrySet()) {
      String key = entry.getKey();
      Object value = entry.getValue();
      requireValidKey(key);
      Objects.requireNonNull(value, "value must not be null: putAll rejects a null value (null is never cached)");
      batch.put(key, value);
    }
    hotKeyCache.putAll(batch, opts.hardTtlMs(), opts.softTtlMs(), opts.isSync(), opts.isImmediate());
  }

  @Override
  public void invalidate(String cacheKey, @Nullable InvalidatePolicy options) {
    requireValidKey(cacheKey);
    hotKeyCache.invalidate(cacheKey, orDefault(options, InvalidatePolicy.defaults()));
  }

  @Override
  public void invalidateAll(Collection<String> cacheKeys, @Nullable InvalidatePolicy options) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    InvalidatePolicy opts = orDefault(options, InvalidatePolicy.defaults());
    List<String> unique = distinctValidKeys(cacheKeys);
    if (!unique.isEmpty()) {
      hotKeyCache.invalidate(unique, opts);
    }
  }

  @Override
  public void invalidatePrefix(String prefix, @Nullable InvalidatePolicy options) {
    requireValidPrefix(prefix);
    hotKeyCache.clearPrefix(prefix, orDefault(options, InvalidatePolicy.defaults()));
  }

  @Override
  public void clearAll(@Nullable InvalidatePolicy options) {
    hotKeyCache.clear(orDefault(options, InvalidatePolicy.defaults()));
  }

  @Override
  public void refresh(String cacheKey, Supplier<?> reader, @Nullable RefreshPolicy policy) {
    requireValidKey(cacheKey);
    Objects.requireNonNull(reader, "reader must not be null");
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    // Resolve the pattern TTL contract at the boundary: an absent key rebuilt by the refresh must
    // live under the same lifetime a read-through fill would give it.
    hotKeyCache.refresh(cacheKey, reader, opts, policies.resolve(cacheKey).ttl());
  }

  @Override
  public void refresh(String cacheKey, CacheLoader<?> loader, @Nullable RefreshPolicy policy) {
    requireValidKey(cacheKey);
    Objects.requireNonNull(loader, "loader must not be null");
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    hotKeyCache.refresh(cacheKey, loader, opts, policies.resolve(cacheKey).ttl());
  }

  @Override
  public void refresh(String cacheKey, @Nullable RefreshPolicy policy) {
    requireValidKey(cacheKey);
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    ResolvedKeyPolicy resolved = policies.resolve(cacheKey);
    // Resolve before touching the cache: a pattern with no loader is a wiring error, not a no-op.
    hotKeyCache.refresh(cacheKey, requireBackgroundLoader(cacheKey, resolved), opts, resolved.ttl());
  }

  @Override
  public void refreshAll(Map<String, ? extends Supplier<?>> loaders, @Nullable RefreshPolicy policy) {
    Objects.requireNonNull(loaders, "loaders must not be null");
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    if (loaders.isEmpty()) {
      return;
    }
    // Validate and snapshot every entry before submitting anything: argument errors are caller
    // errors, not per-key loader failures. The snapshot also closes the race where a concurrent
    // map insertion between validation and submission could bypass the checks.
    List<Runnable> tasks = new ArrayList<>(loaders.size());
    for (Map.Entry<String, ? extends Supplier<?>> entry : loaders.entrySet()) {
      String key = entry.getKey();
      Supplier<?> reader = entry.getValue();
      requireValidKey(key);
      Objects.requireNonNull(reader, "loader must not be null");
      // Resolved here, not inside the task: the fan-out thread should only load and apply.
      Ttl contract = policies.resolve(key).ttl();
      tasks.add(() -> hotKeyCache.refresh(key, reader, opts, contract));
    }
    refreshBatch(tasks, opts);
  }

  @Override
  public void refreshAll(Collection<String> cacheKeys, BatchCacheLoader<?> loader, @Nullable RefreshPolicy policy) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    Objects.requireNonNull(loader, "loader must not be null");
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    List<String> keys = distinctValidKeys(cacheKeys);
    if (keys.isEmpty()) {
      return;
    }
    hotKeyCache.refreshAll(keys, loader, opts, policies::resolveTtl);
  }

  @Override
  public void refreshAll(Collection<String> cacheKeys, @Nullable RefreshPolicy policy) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    List<String> keys = distinctValidKeys(cacheKeys);
    if (keys.isEmpty()) {
      return;
    }
    // Resolve every key before submitting anything: a key whose pattern declares no loader is a
    // wiring error, and half-submitting the batch would leave the caller unable to tell which keys
    // were refreshed. Identical BatchCacheLoader instances are grouped by identity into one batch
    // task; single-loader keys get one task each.
    BatchBuckets batches = null;
    List<Runnable> tasks = new ArrayList<>();
    for (String key : keys) {
      ResolvedKeyPolicy resolved = policies.resolve(key);
      BatchCacheLoader<Object> batch = resolved.batchLoader();
      Ttl contract = resolved.ttl();
      if (batch != null) {
        if (batches == null) {
          batches = new BatchBuckets();
        }
        batches.add(batch, key, contract);
      } else {
        CacheLoader<Object> loader = requireBackgroundLoader(key, resolved);
        tasks.add(() -> hotKeyCache.refresh(key, loader, opts, contract));
      }
    }

    if (batches != null) {
      Map<String, Ttl> resolvedBatchTtls = Objects.requireNonNull(batches.ttls);
      for (BatchGroup group : batches.order) {
        tasks.add(() -> hotKeyCache.refreshAll(group.keys(), group.loader(), opts, resolvedBatchTtls::get));
      }
    }
    refreshBatch(tasks, opts);
  }

  /**
   * Runs one refresh task per key (or per batch group): a single task on the calling thread, a
   * larger batch on the refresh executor. Both {@code refreshAll} shapes go through here, so their
   * transaction isolation, admission and failure semantics cannot drift.
   *
   * <p>Per-key isolation: one failing task does not abort the batch — a failed key is collected and
   * the fan-out keeps submitting while the executor accepts. The first failure is rethrown after the
   * fan-out settles, with the rest attached as suppressed. A submission failure stops further
   * submission but still waits for every task already accepted.
   *
   * @param tasks  the built tasks, one per validated key or batch group
   * @param policy the refresh options governing transaction timing
   */
  private void refreshBatch(List<Runnable> tasks, RefreshPolicy policy) {
    // One entry: run on the calling thread. A fan-out task would add a queue
    // allocation, a thread switch and a future to wait on for no parallelism.
    if (tasks.size() == 1) {
      tasks.get(0).run();
      return;
    }
    // The fan-out threads carry no transaction context; defer the whole batch to afterCommit unless
    // immediate is set so a rollback cannot publish or broadcast values the transaction never
    // committed. Outside a transaction this runs inline, and the afterCommit-callback guard keeps
    // the per-key refresh from deferring a second time.
    TransactionSupport.run(policy.isImmediate(), () -> submitBatch(tasks));
  }

  /**
   * Fans one built batch out on the refresh executor and rethrows the first failure after joining
   * every accepted task.
   *
   * @param tasks the built tasks
   */
  private void submitBatch(List<Runnable> tasks) {
    // Independent per key: fan out so one slow loader cannot head-block the rest, and rethrow
    // the first failure after the fan-out settles. The injected refresh pool keeps this off the
    // JVM-global common pool; its admission policy owns back-pressure.
    Executor executor = refreshExecutor != null ? refreshExecutor : ForkJoinPool.commonPool();
    List<CompletableFuture<Void>> futures = new ArrayList<>(tasks.size());
    Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
    try {
      for (Runnable task : tasks) {
        try {
          futures.add(
            CompletableFuture.runAsync(
              () -> {
                try {
                  task.run();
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
    Throwable primary = failures.poll();
    if (primary == null) {
      return;
    }

    BatchFailures batchFailures = new BatchFailures(primary);
    for (Throwable next; (next = failures.poll()) != null; ) {
      batchFailures.record(next);
    }
    batchFailures.rethrow();
  }

  private static BatchFailures recordFailure(@Nullable BatchFailures failures, Throwable failure) {
    if (failures == null) {
      return new BatchFailures(failure);
    }
    failures.record(failure);
    return failures;
  }

  /**
   * Checks every value of an engine result map against {@code type} and returns the same map
   * retyped. The engine's batch reads hand back a freshly allocated map no other caller holds, so a
   * checked retype needs no copy.
   *
   * @param raw  the engine-owned key → non-null value map
   * @param type the expected value class
   * @param <V>  the value type
   * @return {@code raw}, every value verified assignable to {@code type}
   * @throws ClassCastException when a value is not assignable to {@code type}
   */
  @SuppressWarnings("unchecked")
  private static <V> Map<String, V> castMap(Map<String, Object> raw, Class<V> type) {
    for (Object value : raw.values()) {
      if (!type.isInstance(value)) {
        throw new ClassCastException("Cannot cast " + value.getClass().getName() + " to " + type.getName());
      }
    }
    return (Map<String, V>) (Object) raw;
  }

  @Override
  public Zeta.Detector detector() {
    return detectorView;
  }

  @Override
  public Zeta.Unsafe unsafe() {
    return unsafeView;
  }

  @Override
  public ZetaCacheStats stats() {
    return hotKeyCache.stats();
  }

  /**
   * Normalizes a {@code null} options argument to the verb's default policy, so every engine call
   * receives a non-null policy and the facade's documented "null = defaults" rule has one home.
   *
   * @param value    the caller-supplied option, possibly {@code null}
   * @param fallback the verb's default option
   * @param <T>      the option type
   * @return {@code value} when non-null, otherwise {@code fallback}
   */
  private static <T> T orDefault(@Nullable T value, T fallback) {
    return value == null ? fallback : value;
  }

  /**
   * Returns the policy's declared background loader, failing fast when none was registered so a
   * missing loader is surfaced as a wiring error rather than a miss.
   *
   * @param cacheKey the business key being served
   * @param policy   the resolved key policy
   * @return the pattern's background loader
   * @throws IllegalStateException when the pattern declares no loader
   */
  private static CacheLoader<Object> requireBackgroundLoader(String cacheKey, ResolvedKeyPolicy policy) {
    CacheLoader<Object> loader = policy.loader();
    if (loader == null) {
      throw new IllegalStateException(
        "no pattern declares a background loader for key '" +
          CacheKeysPolicy.formatForLog(cacheKey) +
          "'; register one, or supply an explicit loader"
      );
    }
    return loader;
  }

  /** Non-blocking {@link CompletionStage} view over the cache engine. */
  private final class AsyncView implements Zeta.Async {

    @Override
    public <V> CompletionStage<@Nullable V> get(
      String cacheKey,
      Supplier<? extends CompletionStage<@Nullable V>> asyncLoader,
      @Nullable GetPolicy options
    ) {
      requireValidKey(cacheKey);
      Objects.requireNonNull(asyncLoader, "asyncLoader must not be null");
      return hotKeyCache.getAsync(cacheKey, asyncLoader, orDefault(options, GetPolicy.defaults()));
    }

    @Override
    public <V> CompletionStage<Map<String, V>> getAll(
      Collection<String> cacheKeys,
      Function<Set<String>, ? extends CompletionStage<? extends @Nullable Map<String, V>>> batchLoader,
      @Nullable GetPolicy options
    ) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      Objects.requireNonNull(batchLoader, "batchLoader must not be null");
      return hotKeyCache.getAllAsync(
        distinctValidKeys(cacheKeys),
        batchLoader,
        orDefault(options, GetPolicy.defaults())
      );
    }

    @Override
    public <V> CompletionStage<@Nullable V> refresh(
      String cacheKey,
      Supplier<? extends CompletionStage<@Nullable V>> asyncLoader,
      @Nullable RefreshPolicy policy
    ) {
      requireValidKey(cacheKey);
      Objects.requireNonNull(asyncLoader, "asyncLoader must not be null");
      RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
      return hotKeyCache.refreshAsync(cacheKey, asyncLoader, opts, policies.resolve(cacheKey).ttl());
    }
  }

  /**
   * Raw-table escape-hatch view. A dedicated projection (not the facade) so
   * callers cannot cast through to the full facade — the same pattern as
   * {@link DetectorView}.
   */
  private final class UnsafeView implements Zeta.Unsafe {

    @Override
    public Map<String, EntryView> entries() {
      return hotKeyCache.entrySnapshot();
    }

    @Override
    public void cleanUp() {
      hotKeyCache.cleanUp();
    }

    @Override
    public void forgetDedup(String... cacheKeys) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      if (cacheKeys.length == 0) {
        return;
      }
      String[] keys = cacheKeys.clone();
      for (String cacheKey : keys) {
        requireValidKey(cacheKey);
      }
      hotKeyCache.forgetDedup(keys);
    }
  }

  private final class DetectorView implements Zeta.Detector {

    @Override
    public void tag(String cacheKey, long count, TagMode mode) {
      requireValidKey(cacheKey);
      Assert.isTrue(count > 0, () -> "count must be positive, but got: " + count);
      Objects.requireNonNull(mode, "mode must not be null");
      hotKeyCache.recordAccess(cacheKey, count, mode);
    }

    @Override
    public void tagAll(Collection<String> cacheKeys, TagMode mode) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      Objects.requireNonNull(mode, "mode must not be null");
      if (cacheKeys.isEmpty()) {
        return;
      }
      Map<String, Long> counts = new LinkedHashMap<>(CollectionSizing.capacity(cacheKeys.size()));
      for (String cacheKey : cacheKeys) {
        requireValidKey(cacheKey);
        counts.merge(cacheKey, 1L, Long::sum);
      }
      hotKeyCache.recordAccess(counts, mode);
    }

    @Override
    public void tagAll(Map<String, Long> keyCounts, TagMode mode) {
      Objects.requireNonNull(keyCounts, "keyCounts must not be null");
      Objects.requireNonNull(mode, "mode must not be null");
      if (keyCounts.isEmpty()) {
        return;
      }
      Map<String, Long> snapshot = new LinkedHashMap<>(CollectionSizing.capacity(keyCounts.size()));
      for (Map.Entry<String, Long> entry : keyCounts.entrySet()) {
        String key = entry.getKey();
        Long count = entry.getValue();
        requireValidKey(key);
        Objects.requireNonNull(count, "count must not be null");
        Assert.isTrue(
          count > 0,
          () -> "count must be positive for key '" + CacheKeysPolicy.formatForLog(key) + "', but got: " + count
        );
        snapshot.put(key, count);
      }
      hotKeyCache.recordAccess(snapshot, mode);
    }

    @Override
    public boolean isClusterHealthy() {
      return heatView != null && heatView.isClusterHealthy();
    }

    @Override
    public int aliveWorkers() {
      return heatView != null ? heatView.aliveWorkers() : 0;
    }

    @Override
    public boolean isLocalHot(String cacheKey) {
      return queryHeat(cacheKey, HeatView::isLocalHot);
    }

    @Override
    public boolean isClusterHot(String cacheKey) {
      return queryHeat(cacheKey, HeatView::isClusterHot);
    }

    @Override
    public boolean isHot(String cacheKey) {
      return queryHeat(cacheKey, HeatView::isHot);
    }

    @Override
    public @Nullable HeatLease clusterLease(String cacheKey) {
      requireValidKey(cacheKey);
      return heatView != null ? heatView.clusterLease(cacheKey) : null;
    }

    @Override
    public List<TopKey> localTopKeys(int limit) {
      // Validate before the detector check: every deployment must reject the same arguments.
      Assert.isTrue(limit >= 0, () -> "limit must be non-negative, but got: " + limit);
      if (limit == 0 || appTopK == null) {
        return List.of();
      }
      List<Item> items = appTopK.listTopN(limit);
      if (items.isEmpty()) {
        return List.of();
      }
      // Project the detector's internal Item rows onto the public TopKey record.
      List<TopKey> result = new ArrayList<>(items.size());
      for (Item item : items) {
        result.add(new TopKey(item.key(), item.count()));
      }
      return Collections.unmodifiableList(result);
    }

    /**
     * Validates the key and answers one heat predicate, treating an unwired heat source as "cold".
     *
     * @param cacheKey  the key to inspect
     * @param predicate the heat query to run against the wired view
     * @return the predicate's answer, or {@code false} when no heat view is wired
     */
    private boolean queryHeat(String cacheKey, BiPredicate<HeatView, String> predicate) {
      requireValidKey(cacheKey);
      return heatView != null && predicate.test(heatView, cacheKey);
    }
  }

  /** Proactive async warming, renewal, and warming-policy view over the engine and policy store. */
  private record WarmView(HotKeyCache cache, KeyPolicyStore policies) implements Zeta.Warm {
    @Override
    public CompletionStage<WarmOutcome> prewarm(String cacheKey) {
      requireValidKey(cacheKey);
      return WarmGate.prewarm(cacheKey, policies, cache, null);
    }

    @Override
    public CompletionStage<WarmOutcome> prewarm(String cacheKey, CacheLoader<?> loader) {
      requireValidKey(cacheKey);
      Objects.requireNonNull(loader, "loader must not be null");
      return WarmGate.prewarm(cacheKey, loader, policies, cache);
    }

    @Override
    public CompletionStage<Map<String, WarmOutcome>> prewarmAll(Collection<String> cacheKeys) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      return runBatch(cacheKeys, keys ->
        dispatchPatternWarm(
          keys,
          (groupKeys, batch) -> cache.warmBatchAsync(groupKeys, batch, policies::resolveTtl),
          key -> WarmGate.prewarm(key, policies, cache, null)
        )
      );
    }

    @Override
    public CompletionStage<Map<String, WarmOutcome>> prewarmAll(
      Collection<String> cacheKeys,
      BatchCacheLoader<?> loader
    ) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      Objects.requireNonNull(loader, "loader must not be null");
      return runBatch(cacheKeys, keys -> cache.warmBatchAsync(keys, loader, policies::resolveTtl));
    }

    @Override
    public CompletionStage<WarmOutcome> renew(String cacheKey) {
      requireValidKey(cacheKey);
      return WarmGate.renew(cacheKey, policies, cache);
    }

    @Override
    public CompletionStage<WarmOutcome> renew(String cacheKey, CacheLoader<?> loader) {
      requireValidKey(cacheKey);
      Objects.requireNonNull(loader, "loader must not be null");
      return WarmGate.renew(cacheKey, loader, policies, cache);
    }

    @Override
    public CompletionStage<Map<String, WarmOutcome>> renewAll(Collection<String> cacheKeys) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      return runBatch(cacheKeys, keys ->
        dispatchPatternWarm(keys, cache::renewBatchAsync, key -> WarmGate.renew(key, policies, cache))
      );
    }

    @Override
    public CompletionStage<Map<String, WarmOutcome>> renewAll(
      Collection<String> cacheKeys,
      BatchCacheLoader<?> loader
    ) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      Objects.requireNonNull(loader, "loader must not be null");
      return runBatch(cacheKeys, keys -> cache.renewBatchAsync(keys, loader));
    }

    @Override
    public KeyPolicyView resolve(String cacheKey) {
      requireValidKey(cacheKey);
      return policies.view(cacheKey);
    }

    @Override
    public KeyPolicyView resolvePattern(String pattern) {
      return policies.viewPattern(KeyPattern.parse(pattern));
    }

    @Override
    public KeyPolicyView defaultPolicy() {
      return policies.defaultView();
    }

    @Override
    public boolean isEnabled() {
      return policies.isWarmEnabled();
    }

    @Override
    public boolean isKeepWarmArmed(String cacheKey) {
      requireValidKey(cacheKey);
      return cache.isKeepWarmArmed(cacheKey);
    }

    /**
     * Splits validated keys into pattern-backed batch groups (grouped by identical
     * {@link BatchCacheLoader} instance) and single-key tasks, runs each group or key, and merges
     * the outcomes back into an unmodifiable insertion-ordered map in the caller's key order.
     *
     * @param keys         the validated, distinct, non-empty business keys
     * @param batchRunner  runs one group of keys sharing a batch loader
     * @param singleRunner runs one key through the single-key path
     * @return a stage completing with the merged outcome map
     */
    private CompletionStage<Map<String, WarmOutcome>> dispatchPatternWarm(
      List<String> keys,
      BiFunction<List<String>, BatchCacheLoader<Object>, CompletionStage<Map<String, WarmOutcome>>> batchRunner,
      Function<String, CompletionStage<WarmOutcome>> singleRunner
    ) {
      BatchBuckets batches = null;
      List<String> singles = null;
      for (String key : keys) {
        BatchCacheLoader<Object> batch = policies.resolve(key).batchLoader();
        if (batch != null) {
          if (batches == null) {
            batches = new BatchBuckets();
          }
          batches.add(batch, key);
        } else {
          if (singles == null) {
            singles = new ArrayList<>();
          }
          singles.add(key);
        }
      }

      if (batches != null && batches.order.size() == 1 && singles == null) {
        BatchGroup only = batches.order.get(0);
        return batchRunner.apply(only.keys(), only.loader());
      }

      List<CompletableFuture<Map<String, WarmOutcome>>> stages = new ArrayList<>(
        (batches == null ? 0 : batches.order.size()) + (singles == null ? 0 : singles.size())
      );

      if (batches != null) {
        for (BatchGroup group : batches.order) {
          stages.add(batchRunner.apply(group.keys(), group.loader()).toCompletableFuture());
        }
      }

      if (singles != null) {
        for (String key : singles) {
          stages.add(
            singleRunner
              .apply(key)
              .thenApply(outcome -> Map.of(key, outcome))
              .toCompletableFuture()
          );
        }
      }

      return CompletableFuture.allOf(stages.toArray(CompletableFuture[]::new)).thenApply(ignored -> {
        Map<String, WarmOutcome> merged = new HashMap<>(CollectionSizing.capacity(keys.size()));
        for (CompletableFuture<Map<String, WarmOutcome>> stage : stages) {
          merged.putAll(stage.join());
        }

        // Re-order by the caller's input key order: groups and singles complete out of order.
        Map<String, WarmOutcome> ordered = new LinkedHashMap<>(CollectionSizing.capacity(keys.size()));
        for (String key : keys) {
          ordered.put(key, Objects.requireNonNull(merged.get(key), key));
        }
        return Collections.unmodifiableMap(ordered);
      });
    }

    /**
     * Filters keys once at the boundary, fast-pathing empty collections and a closed warm switch
     * before dispatching to a batch runner.
     *
     * @param cacheKeys the caller's business keys
     * @param runner    the batch runner over validated, distinct keys
     * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
     */
    private CompletionStage<Map<String, WarmOutcome>> runBatch(
      Collection<String> cacheKeys,
      Function<List<String>, CompletionStage<Map<String, WarmOutcome>>> runner
    ) {
      List<String> keys = distinctValidKeys(cacheKeys);
      if (keys.isEmpty()) {
        return CompletableFuture.completedStage(Map.of());
      }
      if (!policies.isWarmEnabled()) {
        return disabledOutcomes(keys);
      }
      return runner.apply(keys);
    }

    /**
     * Answers {@link WarmOutcome#DISABLED} for every key of a batch when the global warm switch is
     * closed, without touching the source or spending a background permit.
     *
     * @param keys the validated, distinct keys
     * @return a completed stage carrying one {@code DISABLED} outcome per key
     */
    private static CompletionStage<Map<String, WarmOutcome>> disabledOutcomes(List<String> keys) {
      Map<String, WarmOutcome> disabled = new LinkedHashMap<>(CollectionSizing.capacity(keys.size()));
      for (String key : keys) {
        disabled.put(key, WarmOutcome.DISABLED);
      }
      return CompletableFuture.completedStage(Collections.unmodifiableMap(disabled));
    }
  }

  private static final class BatchBuckets {

    private final Map<BatchCacheLoader<Object>, List<String>> groups = new IdentityHashMap<>();
    private final List<BatchGroup> order = new ArrayList<>();
    private @Nullable Map<String, Ttl> ttls;

    private void add(BatchCacheLoader<Object> batch, String key) {
      List<String> group = groups.get(batch);
      if (group == null) {
        group = new ArrayList<>();
        groups.put(batch, group);
        order.add(new BatchGroup(batch, group));
      }
      group.add(key);
    }

    private void add(BatchCacheLoader<Object> batch, String key, Ttl ttl) {
      add(batch, key);
      if (ttls == null) {
        ttls = new HashMap<>();
      }
      ttls.put(key, ttl);
    }
  }

  private record BatchGroup(BatchCacheLoader<Object> loader, List<String> keys) {}
}
