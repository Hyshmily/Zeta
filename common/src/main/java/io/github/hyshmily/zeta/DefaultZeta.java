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

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.EntryView;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.TransactionSupport;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BatchCacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.PutPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.RefreshPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.exception.ZetaModeException;
import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.heat.WarmGate;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.model.ZetaCacheStats;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.policy.ResolvedKeyPolicy;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import java.time.Duration;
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
 * {@link HotKeyCache}, and the sub-plane views
 * ({@link Zeta.Warm warm()}, {@link Zeta.Detector detector()},
 * {@link Zeta.Unsafe unsafe()}) are projected from the same
 * components. The facade adds only orchestration that has no better home:
 * argument validation, option normalization, deployment-mode gating, the
 * bulk-refresh fan-out, and the projections themselves.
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

  /** App-side TopK sketch (read side). {@code null} when the detector is not wired. */
  private final @Nullable TopK appTopK;
  private final @Nullable HeatView heatView;
  /** Core cache engine. {@code null} in Worker-only deployments. */
  private final @Nullable HotKeyCache hotKeyCache;
  /**
   * Executor for fan-out bulk operations ({@link #refreshAll}). Wired from the
   * dedicated refresh pool ({@code hotKeyExecutor}) by the auto-configuration;
   * when absent (direct construction, mostly tests) the bulk path falls back to
   * the common pool. The pool is shared and never shut down here.
   */
  private final @Nullable Executor refreshExecutor;
  private final @Nullable KeyPolicyRegistry policies;

  /** Shared sub-plane views; all are stateless projections. */
  private final Zeta.@Nullable Warm warmView;
  private final Zeta.Unsafe unsafeView = new UnsafeView();
  private final Zeta.Detector detectorView = new DetectorView();

  /**
   * Creates the facade over the wired engine, policy registry and heat view.
   *
   * @param hotKeyCache     the cache engine, or {@code null} in Worker-only mode
   * @param appTopK         the app-side detector, or {@code null} when not wired
   * @param refreshExecutor the dedicated bulk-refresh pool, or {@code null}
   * @param policies        the warming policy registry, or {@code null}
   * @param heatView        the heat query, or {@code null}
   */
  @Internal
  public DefaultZeta(
    @Nullable HotKeyCache hotKeyCache,
    @Nullable TopK appTopK,
    @Nullable Executor refreshExecutor,
    @Nullable KeyPolicyRegistry policies,
    @Nullable HeatView heatView
  ) {
    this.appTopK = appTopK;
    this.hotKeyCache = hotKeyCache;
    this.refreshExecutor = refreshExecutor;
    this.policies = policies;
    this.heatView = heatView;
    this.warmView = hotKeyCache != null && policies != null ? new WarmView(hotKeyCache, policies) : null;
  }

  /**
   * Returns the warming-policy view over the pattern registry.
   *
   * @return the warming policy view
   * @throws ZetaModeException when no app-side cache/policy registry is available
   */
  @Override
  public Zeta.Warm warm() {
    // Both collaborators are verified before the view is handed out so Worker-only or unwired
    // deployments fail fast at entry and WarmView holds strictly non-null collaborators.
    if (warmView == null) {
      requireAppCache("warm");
      requirePolicies("warm");
    }
    return Objects.requireNonNull(warmView);
  }

  @Override
  public void tag(String cacheKey, long count, TagMode mode) {
    requireValidKey(cacheKey);
    Assert.isTrue(count > 0, () -> "count must be positive, but got: " + count);
    Objects.requireNonNull(mode, "mode must not be null");
    requireAppCache("tag").recordAccess(cacheKey, count, mode);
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
      requireValidKey(cacheKey);
      counts.merge(cacheKey, 1L, Long::sum);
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
      requireValidKey(key);
      Objects.requireNonNull(count, "count must not be null");
      Assert.isTrue(
        count > 0,
        () -> "count must be positive for key '" + CacheKeysPolicy.formatForLog(key) + "', but got: " + count
      );
      snapshot.put(key, count);
    }
    cache.recordAccess(snapshot, mode);
  }

  @Override
  public <V> @Nullable V get(String cacheKey, CacheLoader<String, V> loader, @Nullable GetPolicy options) {
    return requireAppCache("get", cacheKey, loader, "loader").get(
      cacheKey,
      loader,
      orDefault(options, GetPolicy.defaults())
    );
  }

  @Override
  public <V> @Nullable V get(String cacheKey, Supplier<V> reader, @Nullable GetPolicy options) {
    return requireAppCache("get", cacheKey, reader, "reader").get(
      cacheKey,
      reader,
      orDefault(options, GetPolicy.defaults())
    );
  }

  @Override
  public <T> @Nullable T peek(String cacheKey) {
    return requireAppCache("peek", cacheKey).peek(cacheKey);
  }

  @Override
  public <T> @Nullable T peek(String cacheKey, Class<T> type) {
    return requireAppCache("peek", cacheKey, type, "type").peek(cacheKey, type);
  }

  @Override
  public @Nullable EntryView peekEntry(String cacheKey) {
    return requireAppCache("peekEntry", cacheKey).peekEntry(cacheKey);
  }

  @Override
  public <T> Map<String, T> peekAll(Collection<String> cacheKeys) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    return requireAppCache("peekAll").peekAll(distinctValidKeys(cacheKeys));
  }

  @Override
  public <T> Map<String, T> peekAll(Collection<String> cacheKeys, Class<T> type) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    Objects.requireNonNull(type, "type must not be null");
    return requireAppCache("peekAll").peekAll(distinctValidKeys(cacheKeys), type);
  }

  @Override
  public Map<String, EntryView> peekEntries(Collection<String> cacheKeys) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    return requireAppCache("peekEntries").peekEntries(distinctValidKeys(cacheKeys));
  }

  @Override
  public <V> @Nullable V lookup(String cacheKey, boolean report) {
    return requireAppCache("lookup", cacheKey).lookup(cacheKey, report);
  }

  @Override
  public <V> Map<String, V> lookupAll(Collection<String> cacheKeys, boolean report) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    return requireAppCache("lookupAll").lookupAll(distinctValidKeys(cacheKeys), report);
  }

  @Override
  public void put(String cacheKey, Object value, @Nullable PutPolicy options) {
    requireValidKey(cacheKey);
    // Null is never cached: a null put is a caller error.
    Objects.requireNonNull(value, "value must not be null: put(key, null) is rejected (null is never cached)");
    PutPolicy opts = orDefault(options, PutPolicy.defaults());
    HotKeyCache cache = requireAppCache("put");
    if (opts.sync()) {
      cache.putThrough(cacheKey, value, opts.hardTtlMs(), opts.softTtlMs());
    } else {
      cache.putLocal(cacheKey, value, opts.hardTtlMs(), opts.softTtlMs());
    }
  }

  @Override
  public void putAll(Map<String, ?> entries, @Nullable PutPolicy options) {
    Objects.requireNonNull(entries, "entries must not be null");
    PutPolicy opts = orDefault(options, PutPolicy.defaults());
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
      requireValidKey(key);
      Objects.requireNonNull(value, "value must not be null: putAll rejects a null value (null is never cached)");
      batch.put(key, value);
    }
    cache.putAll(batch, opts.hardTtlMs(), opts.softTtlMs(), opts.sync());
  }

  @Override
  public void invalidate(String cacheKey, @Nullable InvalidatePolicy options) {
    requireAppCache("invalidate", cacheKey).invalidate(cacheKey, orDefault(options, InvalidatePolicy.defaults()));
  }

  @Override
  public void invalidateAll(Collection<String> cacheKeys, @Nullable InvalidatePolicy options) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    InvalidatePolicy opts = orDefault(options, InvalidatePolicy.defaults());
    HotKeyCache cache = requireAppCache("invalidateAll");
    // Drop invalid elements and collapse duplicates once at the boundary so the engine neither
    // re-validates keys nor allocates duplicate stamps or wire entries.
    List<String> keys = distinctValidKeys(cacheKeys);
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
    requireValidPrefix(prefix);
    InvalidatePolicy opts = orDefault(options, InvalidatePolicy.defaults());
    requireAppCache("clearPrefix").clearPrefix(prefix, opts);
  }

  @Override
  public <V> Map<String, V> getAll(
    Collection<String> cacheKeys,
    BatchCacheLoader<String, V> loader,
    @Nullable GetPolicy options
  ) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    Objects.requireNonNull(loader, "loader must not be null");
    GetPolicy batch = orDefault(options, GetPolicy.defaults());
    HotKeyCache cache = requireAppCache("getAll");
    // Filter invalid elements and collapse duplicates once at the boundary so the engine assumes
    // validated, distinct keys.
    return cache.getAll(distinctValidKeys(cacheKeys), loader, batch);
  }

  @Override
  public <V> void refresh(String cacheKey, Supplier<V> reader, @Nullable RefreshPolicy policy) {
    // Bump-before-load ordering lives in HotKeyCache#refresh: a concurrent
    // synced put during the load holds the newer version and the stale apply
    // is skipped instead of regressing it.
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    HotKeyCache cache = requireAppCache("refresh", cacheKey, reader, "reader");
    cache.refresh(cacheKey, reader, opts, contractOf(cacheKey));
  }

  @Override
  public <V> void refresh(String cacheKey, CacheLoader<String, V> loader, @Nullable RefreshPolicy policy) {
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    HotKeyCache cache = requireAppCache("refresh", cacheKey, loader, "loader");
    cache.refresh(cacheKey, loader, opts, contractOf(cacheKey));
  }

  @Override
  public void refresh(String cacheKey, @Nullable RefreshPolicy policy) {
    requireValidKey(cacheKey);
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    HotKeyCache cache = requireAppCache("refresh");
    ResolvedKeyPolicy resolved = requirePolicies("refresh").resolve(cacheKey);
    cache.refresh(cacheKey, requireBackgroundLoader(cacheKey, resolved), opts, resolved.ttl());
  }

  /**
   * A pattern's declared lifetime for a key, or {@code null} when this deployment wired no
   * policy registry (direct construction, mostly tests).
   *
   * <p>A refresh of an absent key has no resident lifetime to inherit, so it stores under this
   * contract; {@code null} is the documented "no declaration to honor" answer, which leaves the
   * global defaults as the only lifetime available.
   *
   * @param cacheKey the business key
   * @return the pattern's TTL contract, or {@code null}
   */
  private @Nullable TtlContract contractOf(String cacheKey) {
    return policies == null ? null : policies.resolve(cacheKey).ttl();
  }

  @Override
  public void refreshAll(Map<String, ? extends Supplier<?>> loaders, @Nullable RefreshPolicy policy) {
    Objects.requireNonNull(loaders, "loaders must not be null");
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    // The mode check precedes the empty short-circuit: Worker-only deployments throw for every
    // data-plane call, even one that carries no loaders.
    HotKeyCache cache = requireAppCache("refreshAll");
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
      TtlContract contract = contractOf(key);
      tasks.add(() -> cache.refresh(key, reader, opts, contract));
    }
    refreshBatch(tasks, opts);
  }

  @Override
  public <V> void refreshAll(
    Collection<String> cacheKeys,
    BatchCacheLoader<String, V> loader,
    @Nullable RefreshPolicy policy
  ) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    Objects.requireNonNull(loader, "loader must not be null");
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    HotKeyCache cache = requireAppCache("refreshAll");
    List<String> keys = distinctValidKeys(cacheKeys);
    if (keys.isEmpty()) {
      return;
    }
    cache.refreshAll(keys, loader, opts, this::contractOf);
  }

  @Override
  public void refreshAll(Collection<String> cacheKeys, @Nullable RefreshPolicy policy) {
    Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
    RefreshPolicy opts = orDefault(policy, RefreshPolicy.defaults());
    // Both collaborators are checked before the loop, so Worker-only deployments and a missing
    // policy registry reject the call even when it carries no keys.
    HotKeyCache cache = requireAppCache("refreshAll");
    KeyPolicyRegistry registry = requirePolicies("refreshAll");
    List<String> keys = distinctValidKeys(cacheKeys);
    if (keys.isEmpty()) {
      return;
    }
    List<Runnable> tasks = new ArrayList<>(keys.size());
    for (String key : keys) {
      // Resolve before submitting anything: a key whose pattern declares no loader is a wiring
      // error, and half-submitting the batch would leave the caller unable to tell which keys were
      // refreshed. The contract is captured with the loader, so the task resolves nothing.
      ResolvedKeyPolicy resolved = registry.resolve(key);
      CacheLoader<String, Object> loader = requireBackgroundLoader(key, resolved);
      TtlContract contract = resolved.ttl();
      tasks.add(() -> cache.refresh(key, loader, opts, contract));
    }
    refreshBatch(tasks, opts);
  }

  /**
   * Runs one refresh task per key: a single key on the calling thread, a larger batch on the refresh
   * executor. Both {@code refreshAll} shapes go through here, so their transaction isolation,
   * admission and failure semantics cannot drift.
   *
   * <p>Per-key isolation: one failing task does not abort the batch — a failed key is collected and
   * the fan-out keeps submitting while the executor accepts. The first failure is rethrown after the
   * fan-out settles, with the rest attached as suppressed. A submission failure stops further
   * submission but still waits for every task already accepted.
   *
   * @param tasks  the built tasks, one per validated key
   * @param policy the refresh options governing transaction timing
   */
  private void refreshBatch(List<Runnable> tasks, RefreshPolicy policy) {
    // One entry: run on the calling thread. A fan-out task would add a queue
    // allocation, a thread switch and a future to wait on for no parallelism.
    if (tasks.size() == 1) {
      try {
        tasks.get(0).run();
      } catch (Throwable failure) {
        rethrow(failure);
      }
      return;
    }
    // The fan-out threads carry no transaction context; defer the whole batch to afterCommit unless
    // immediate is set so a rollback cannot publish or broadcast values the transaction never
    // committed. Outside a transaction this runs inline, and the afterCommit-callback guard keeps
    // the per-key refresh from deferring a second time.
    TransactionSupport.run(policy.immediate(), () -> submitBatch(tasks));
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
    // All tasks have settled, so the queue is quiescent: poll the first and build
    // the identity set only when a second failure actually needs it. Promote the
    // first fatal Error so it is never buried under a RuntimeException.
    Throwable primary = failures.poll();
    if (primary == null) {
      return;
    }
    if (!failures.isEmpty()) {
      Throwable first = primary;
      if (!(primary instanceof Error)) {
        for (Throwable candidate : failures) {
          if (candidate instanceof Error) {
            primary = candidate;
            break;
          }
        }
      }
      Set<Throwable> attached = Collections.newSetFromMap(new IdentityHashMap<>());
      attached.add(primary);
      if (attached.add(first)) {
        attachSuppressed(primary, first);
      }
      for (Throwable next : failures) {
        if (attached.add(next)) {
          attachSuppressed(primary, next);
        }
      }
    }
    rethrow(primary);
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
  public Zeta.Detector detector() {
    return detectorView;
  }

  @Override
  public Zeta.Unsafe unsafe() {
    return unsafeView;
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
    requireValidKey(cacheKey);
    return requireAppCache(operation);
  }

  private HotKeyCache requireAppCache(String operation, String cacheKey, Object source, String sourceName) {
    requireValidKey(cacheKey);
    Objects.requireNonNull(source, sourceName + " must not be null");
    return requireAppCache(operation);
  }

  /**
   * The key policy registry, or a mode exception when the deployment wired no warming plane.
   *
   * @param operation the facade verb for the error message
   * @return the registry
   * @throws ZetaModeException when no registry is available
   */
  private KeyPolicyRegistry requirePolicies(String operation) {
    if (policies == null) {
      throw new ZetaModeException(operation, "the key policy registry is not wired", "an app-side cache");
    }
    return policies;
  }

  private static <T> T orDefault(@Nullable T value, T fallback) {
    return value == null ? fallback : value;
  }

  /**
   * Returns the policy's declared background loader, failing fast when none was registered so a
   * missing loader is surfaced as a wiring error rather than a miss.
   */
  private static CacheLoader<String, Object> requireBackgroundLoader(String cacheKey, ResolvedKeyPolicy policy) {
    CacheLoader<String, Object> loader = policy.loader();
    if (loader == null) {
      throw new IllegalStateException(
        "no pattern declares a background loader for key '" +
          CacheKeysPolicy.formatForLog(cacheKey) +
          "'; register one, or refresh with an explicit loader"
      );
    }
    return loader;
  }

  /**
   * Raw-table escape-hatch view. A dedicated projection (not the facade) so
   * callers cannot cast through to the full facade — the same pattern as
   * {@link DetectorView}.
   */
  private final class UnsafeView implements Zeta.Unsafe {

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
        requireValidKey(cacheKey);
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
  private final class DetectorView implements Zeta.Detector {

    @Override
    public boolean isLocalHot(String cacheKey) {
      return queryHeat("isLocalHot", cacheKey, HeatView::isLocalHot);
    }

    @Override
    public boolean isClusterHot(String cacheKey) {
      return queryHeat("isClusterHot", cacheKey, HeatView::isClusterHot);
    }

    @Override
    public boolean isHot(String cacheKey) {
      return queryHeat("isHot", cacheKey, HeatView::isHot);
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

  /** Proactive async warming, renewal, and warming-policy view over the engine and registry. */
  private static final class WarmView implements Zeta.Warm {

    private final KeyPolicyRegistry policies;
    private final HotKeyCache cache;

    private WarmView(HotKeyCache cache, KeyPolicyRegistry policies) {
      this.policies = policies;
      this.cache = cache;
    }

    @Override
    public CompletionStage<WarmOutcome> prewarm(String cacheKey) {
      requireValidKey(cacheKey);
      return WarmGate.prewarm(cacheKey, policies, cache, null);
    }

    @Override
    public CompletionStage<WarmOutcome> prewarm(String cacheKey, CacheLoader<String, ?> loader) {
      requireValidKey(cacheKey);
      Objects.requireNonNull(loader, "loader must not be null");
      return WarmGate.prewarm(cacheKey, loader, policies, cache);
    }

    @Override
    public CompletionStage<WarmOutcome> prewarm(String cacheKey, CacheLoader<String, ?> loader, Duration hardTtl) {
      requireValidKey(cacheKey);
      Objects.requireNonNull(loader, "loader must not be null");
      return WarmGate.prewarm(cacheKey, loader, hardTtl, policies, cache);
    }

    @Override
    public CompletionStage<WarmOutcome> prewarm(
      String cacheKey,
      CacheLoader<String, ?> loader,
      Duration hardTtl,
      @Nullable Duration softTtl
    ) {
      requireValidKey(cacheKey);
      Objects.requireNonNull(loader, "loader must not be null");
      return WarmGate.prewarm(cacheKey, loader, hardTtl, softTtl, policies, cache);
    }

    @Override
    public CompletionStage<Map<String, WarmOutcome>> prewarmAll(Collection<String> cacheKeys) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      return warmAll(cacheKeys, key -> WarmGate.prewarm(key, policies, cache, null));
    }

    @Override
    public CompletionStage<Map<String, WarmOutcome>> prewarmAll(
      Collection<String> cacheKeys,
      BatchCacheLoader<String, ?> loader
    ) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      Objects.requireNonNull(loader, "loader must not be null");
      return runBatch(cacheKeys, keys -> cache.warmBatchAsync(keys, loader, policies::resolveTtl));
    }

    @Override
    public CompletionStage<Map<String, WarmOutcome>> prewarmAll(
      Collection<String> cacheKeys,
      BatchCacheLoader<String, ?> loader,
      Duration hardTtl
    ) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      Objects.requireNonNull(loader, "loader must not be null");
      TtlContract fixed = policies.resolveDeclaredTtl(TtlPolicy.requireDurationMs(hardTtl, "hardTtl"), 0L);
      return runBatch(cacheKeys, keys -> cache.warmBatchAsync(keys, loader, ignored -> fixed));
    }

    @Override
    public CompletionStage<Map<String, WarmOutcome>> prewarmAll(
      Collection<String> cacheKeys,
      BatchCacheLoader<String, ?> loader,
      Duration hardTtl,
      @Nullable Duration softTtl
    ) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      Objects.requireNonNull(loader, "loader must not be null");
      TtlContract fixed = TtlContract.of(hardTtl, softTtl);
      return runBatch(cacheKeys, keys -> cache.warmBatchAsync(keys, loader, ignored -> fixed));
    }

    @Override
    public CompletionStage<WarmOutcome> renew(String cacheKey) {
      requireValidKey(cacheKey);
      return WarmGate.renew(cacheKey, policies, cache);
    }

    @Override
    public CompletionStage<WarmOutcome> renew(String cacheKey, CacheLoader<String, ?> loader) {
      requireValidKey(cacheKey);
      Objects.requireNonNull(loader, "loader must not be null");
      return WarmGate.renew(cacheKey, loader, policies, cache);
    }

    @Override
    public CompletionStage<Map<String, WarmOutcome>> renewAll(Collection<String> cacheKeys) {
      Objects.requireNonNull(cacheKeys, "cacheKeys must not be null");
      return warmAll(cacheKeys, key -> WarmGate.renew(key, policies, cache));
    }

    @Override
    public CompletionStage<Map<String, WarmOutcome>> renewAll(
      Collection<String> cacheKeys,
      BatchCacheLoader<String, ?> loader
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
     * Submits one async warming/renewal action per distinct valid key, delegating empty-batch and
     * disabled-switch checks to {@link #runBatch}.
     */
    private CompletionStage<Map<String, WarmOutcome>> warmAll(
      Collection<String> cacheKeys,
      Function<String, CompletionStage<WarmOutcome>> action
    ) {
      return runBatch(cacheKeys, keys -> {
        if (keys.size() == 1) {
          String only = keys.get(0);
          return action.apply(only).thenApply(outcome -> Map.of(only, outcome));
        }
        int size = keys.size();
        List<CompletableFuture<WarmOutcome>> futures = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
          futures.add(action.apply(keys.get(i)).toCompletableFuture());
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).thenApply(ignored -> {
          Map<String, WarmOutcome> outcomes = new LinkedHashMap<>(CollectionSizing.capacity(size));
          for (int i = 0; i < size; i++) {
            outcomes.put(keys.get(i), futures.get(i).join());
          }
          return Collections.unmodifiableMap(outcomes);
        });
      });
    }

    /**
     * Filters keys once at the boundary, fast-pathing empty collections and a closed warm switch
     * before dispatching to a single-key fan-out or a sharded batch runner.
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

    private static CompletionStage<Map<String, WarmOutcome>> disabledOutcomes(List<String> keys) {
      Map<String, WarmOutcome> disabled = new LinkedHashMap<>(CollectionSizing.capacity(keys.size()));
      for (String key : keys) {
        disabled.put(key, WarmOutcome.DISABLED);
      }
      return CompletableFuture.completedStage(Collections.unmodifiableMap(disabled));
    }
  }
}
