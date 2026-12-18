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
package io.github.hyshmily.zeta.cache.cachesupport.loader;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;

/**
 * Root loader SPI for batch reads, batch refreshes and batch prewarming: one object, three seams.
 * <ul>
 *   <li>{@link #loadBatch(Set)} answers foreground misses — invoked once per circuit-breaker shard
 *       with an unmodifiable, non-empty key set.</li>
 *   <li>{@link #reloadBatch(Set)} answers background soft-expire refreshes, batch refreshes and
 *       batch prewarms — invoked once per circuit-breaker shard (or once for the whole batch on
 *       {@code refreshAll}) outside the caller's call stack; defaults to {@link #loadBatch(Set)}.</li>
 *   <li>{@link #isCacheable(Object, Object)} answers per-key L1 storage admission before the engine
 *       writes a non-{@code null} value.</li>
 * </ul>
 *
 * <h2>Contract</h2>
 * <ul>
 *   <li>Implementations must be thread-safe.</li>
 *   <li>A missing key is simply absent from (or mapped to {@code null} in) the returned map. A
 *       {@code null} map is treated as "no value for any requested key" rather than an error.</li>
 *   <li>Keys returned in the map that were not requested are ignored: a caller may return a wider
 *       backing query result without writing unrelated keys into L1.</li>
 *   <li>The engine still stamps, guards and commits each key individually, so a concurrent
 *       invalidation refuses the fill for exactly the keys it targeted.</li>
 * </ul>
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * // Plain lambda / method reference: admit every non-null value, reloadBatch delegates to loadBatch
 * Map<String, User> users = zeta.getAll(keys, repo::findAllByKeys);
 *
 * // Custom per-key admission (serve draft entities without caching them)
 * BatchCacheLoader<String, User> loader = BatchCacheLoader.admitting(
 *     repo::findAllByKeys,
 *     (key, user) -> !user.isDraft()
 * );
 * Map<String, User> loaded = zeta.getAll(keys, loader, GetPolicy.defaults());
 *
 * // Separate foreground load (reads request context) and background reload (stateless)
 * BatchCacheLoader<String, Price> priceLoader = BatchCacheLoader.reloading(
 *     keys -> priceClient.fetchWithContext(keys, currentTenant()),
 *     priceClient::fetchAnonymous
 * );
 *
 * // Same SPI powers batch refresh and async batch prewarm without N+1 queries
 * zeta.refreshAll(keys, loader, RefreshPolicy.synced());
 * zeta.warm().prewarmAll(keys, loader);
 * }</pre>
 *
 * @param <K> the key type accepted by this loader ({@code String} on the facade plane)
 * @param <V> the value type produced by this loader
 * @see CacheLoader
 * @see io.github.hyshmily.zeta.Zeta#getAll(java.util.Collection, BatchCacheLoader, io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy)
 */
@FunctionalInterface
@SuppressWarnings("unused")
public interface BatchCacheLoader<K, V> {
  /**
   * Loads every requested key from the application data source in one call.
   *
   * <p>The key set is unmodifiable and belongs to one circuit-breaker shard, so a caller can answer
   * it with a single {@code IN} query.
   *
   * @param keys the keys to load; never {@code null} and never empty
   * @return the loaded values by key, or {@code null} when the source produced none
   */
  @Nullable
  Map<K, V> loadBatch(Set<K> keys);

  /**
   * Reloads a shard of soft-expired keys in one background call.
   *
   * <p>Invoked outside the caller's original call stack and possibly on another thread, so
   * implementations that depend on caller-bound state on foreground misses override this method to
   * reload without that state. Defaults to {@link #loadBatch(Set)}.
   *
   * <p><b>Absent or {@code null} means "no replacement", not "remove"</b> — each key with no
   * replacement skips the apply and keeps serving its stale entry until its hard TTL, exactly as
   * {@link CacheLoader#reload} documents.
   *
   * @param keys the keys to reload; unmodifiable, never {@code null} and never empty
   * @return the reloaded values by key, or {@code null} when no replacement should be applied
   */
  default @Nullable Map<K, V> reloadBatch(Set<K> keys) {
    return loadBatch(keys);
  }

  /**
   * Whether the engine may store this key's loaded value in L1.
   *
   * <p>Consulted per key on commit, with the same semantics as {@link CacheLoader#isCacheable}:
   * {@code false} still serves the value to the caller on foreground misses but skips the L1 store
   * for that key only. Must be thread-safe, cheap, non-blocking and side-effect free.
   *
   * @param key   the key the value was loaded for; never {@code null}
   * @param value the non-{@code null} value about to be stored
   * @return whether the engine may store it
   */
  default boolean isCacheable(K key, V value) {
    return true;
  }

  /**
   * A batch loader that loads through {@code loadBatch} and admits per key through
   * {@code isCacheable}; {@link #reloadBatch} stays the default (delegating to {@code loadBatch}).
   *
   * @param loadBatch   the foreground batch loader
   * @param isCacheable the per-key admission predicate
   * @param <K>         the key type
   * @param <V>         the value type
   * @return a batch loader combining both seams
   * @throws NullPointerException when either argument is {@code null}
   */
  static <K, V> BatchCacheLoader<K, V> admitting(
    Function<? super Set<K>, ? extends @Nullable Map<K, V>> loadBatch,
    BiPredicate<? super K, ? super V> isCacheable
  ) {
    return reloading(loadBatch, loadBatch, isCacheable);
  }

  /**
   * A batch loader that loads through {@code loadBatch} and admits non-{@code null} values
   * through {@code isCacheable}; {@link #reloadBatch} stays the default (delegating to
   * {@code loadBatch}).
   *
   * @param loadBatch   the foreground batch loader
   * @param isCacheable the value-only admission predicate
   * @param <K>         the key type
   * @param <V>         the value type
   * @return a batch loader combining both seams
   * @throws NullPointerException when either argument is {@code null}
   */
  static <K, V> BatchCacheLoader<K, V> admitting(
    Function<? super Set<K>, ? extends @Nullable Map<K, V>> loadBatch,
    Predicate<? super V> isCacheable
  ) {
    Objects.requireNonNull(loadBatch, "loadBatch");
    Objects.requireNonNull(isCacheable, "isCacheable");
    return admitting(loadBatch, (key, value) -> value != null && isCacheable.test(value));
  }

  /**
   * A batch loader whose background soft-expire refreshes go through {@code reloadBatch} while
   * foreground misses go through {@code loadBatch}, admitting every non-{@code null} value.
   *
   * @param loadBatch   the foreground batch loader
   * @param reloadBatch the background-refresh batch loader
   * @param <K>         the key type
   * @param <V>         the value type
   * @return a batch loader combining both seams
   * @throws NullPointerException when either argument is {@code null}
   */
  static <K, V> BatchCacheLoader<K, V> reloading(
    Function<? super Set<K>, ? extends @Nullable Map<K, V>> loadBatch,
    Function<? super Set<K>, ? extends @Nullable Map<K, V>> reloadBatch
  ) {
    Objects.requireNonNull(loadBatch, "loadBatch");
    Objects.requireNonNull(reloadBatch, "reloadBatch");
    return new BatchCacheLoader<>() {
      @Override
      public @Nullable Map<K, V> loadBatch(Set<K> keys) {
        return loadBatch.apply(keys);
      }

      @Override
      public @Nullable Map<K, V> reloadBatch(Set<K> keys) {
        return reloadBatch.apply(keys);
      }
    };
  }

  /**
   * A batch loader combining all three seams: foreground batch load, background batch reload and
   * per-key admission.
   *
   * @param loadBatch   the foreground batch loader
   * @param reloadBatch the background-refresh batch loader
   * @param isCacheable the per-key admission predicate
   * @param <K>         the key type
   * @param <V>         the value type
   * @return a batch loader combining all three seams
   * @throws NullPointerException when any argument is {@code null}
   */
  static <K, V> BatchCacheLoader<K, V> reloading(
    Function<? super Set<K>, ? extends @Nullable Map<K, V>> loadBatch,
    Function<? super Set<K>, ? extends @Nullable Map<K, V>> reloadBatch,
    BiPredicate<? super K, ? super V> isCacheable
  ) {
    Objects.requireNonNull(loadBatch, "loadBatch");
    Objects.requireNonNull(reloadBatch, "reloadBatch");
    Objects.requireNonNull(isCacheable, "isCacheable");
    return new BatchCacheLoader<>() {
      @Override
      public @Nullable Map<K, V> loadBatch(Set<K> keys) {
        return loadBatch.apply(keys);
      }

      @Override
      public @Nullable Map<K, V> reloadBatch(Set<K> keys) {
        return reloadBatch.apply(keys);
      }

      @Override
      public boolean isCacheable(K key, V value) {
        return isCacheable.test(key, value);
      }
    };
  }
}
