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

import java.util.Objects;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Root loader SPI for Zeta's flat {@code String} key space: one object, three seams.
 * <ul>
 *   <li>{@link #load(String)} answers "where does the data come from" — invoked on
 *       foreground cache misses.</li>
 *   <li>{@link #reload(String)} answers the same question for a background refresh —
 *       invoked outside the caller's original call stack, possibly on another
 *       thread; defaults to {@link #load}.</li>
 *   <li>{@link #isCacheable(String, Object)} answers "may this key's value be stored" — the
 *       admission decision consulted before the engine writes a non-{@code null}
 *       value to L1 on the loader's behalf. The read path derives the admission
 *       filter from it, so a caller cannot smuggle an admission decision through
 *       the read options. It receives both the key and the value, so a
 *       key-specific rule needs no second data-source call.</li>
 * </ul>
 *
 * <p><b>Cluster sync plane:</b> the cluster loader is supplied by the
 * application and may be absent. When present, the same SPI fetches
 * authoritative values for a pattern's prewarm/keep-warm and a peer REFRESH;
 * when absent, prewarm is skipped and a peer REFRESH degrades to a local
 * invalidation (a soft-close for a cluster-hot entry).
 *
 * <h2>Contract</h2>
 * <ul>
 *   <li>Implementations must be thread-safe.</li>
 *   <li>Returning {@code null} signals "key absent at the data source" — a
 *       {@code null} result is never cached and never consults
 *       {@link #isCacheable}: the next read re-invokes the loader.</li>
 *   <li>Throwing an unchecked exception signals a load failure: the read path propagates it
 *       to the caller (cluster handlers treat it as a skipped load).</li>
 *   <li>A loader must not re-enter the same key while it is loading it: the
 *       nested read would join the in-flight load it is already inside. The
 *       engine detects that same-thread re-entry and fails it fast with
 *       {@link IllegalStateException}; it never waits on itself. Loading other
 *       keys is allowed, and a direct write during a load is safe — the version
 *       guard orders it.</li>
 * </ul>
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * // Plain lambda loader: isCacheable defaults to true and reload delegates to load
 * User user = zeta.get("users:" + id, key -> repo.findById(id));
 *
 * // Selective admission: serve draft objects to the caller without storing them in L1
 * CacheLoader<User> loader = CacheLoader.admitting(
 *     key -> repo.findByKey(key),
 *     (key, value) -> !value.isDraft()
 * );
 * User current = zeta.get("users:42", loader, GetPolicy.defaults());
 *
 * // Separate foreground load (with caller context) and background reload (stateless)
 * CacheLoader<Quote> quoteLoader = CacheLoader.reloading(
 *     key -> quoteService.fetchInTx(key),
 *     quoteService::fetchReadOnly
 * );
 * zeta.refresh("quotes:AAPL", quoteLoader, RefreshPolicy.synced());
 * }</pre>
 *
 * @param <V> the value type produced by this loader
 * @see BatchCacheLoader
 * @see Zeta
 */
@FunctionalInterface
@SuppressWarnings("unused")
public interface CacheLoader<V> {
  /**
   * Load the value for the given key from the application data source — the
   * foreground miss path. Runs on the calling thread when the read asks for
   * caller-runs, otherwise on the load executor.
   *
   * <p>With caller-runs, a load this call performs completes on the calling thread before
   * the read returns; the caller-affine path takes no timeout. A caller that owns a one-shot
   * invocation chain, a transaction, a security context or MDC therefore requires caller-runs.
   * A same-key follower that joins another call's in-flight load never invokes its own loader,
   * so a loader must not assume {@code load} runs on every read.
   *
   * @param key the business key to load; never {@code null}
   * @return the loaded value, or {@code null} if the key does not exist
   */
  @Nullable
  V load(String key);

  /**
   * Reload the value for the given key — the <b>background-refresh</b> entry
   * point (soft-expire refresh / engine-triggered reload). Invoked outside the
   * caller's original call stack and possibly on another thread, including the
   * caller's own thread when the refresh executor runs inline
   * ({@code CallerRunsPolicy}, a synchronous executor).
   *
   * <p>Implementations that carry caller-bound state — a one-shot invocation
   * chain, a thread-confined transaction or security context — override this
   * method to produce the value without that state. Resuming such state from a
   * refresh is never valid: the state belongs to a call that has already
   * returned or is still in progress.
   *
   * <p>Defaults to {@link #load}, so plain lambdas and method references keep
   * working as loaders. {@link #load} remains the foreground miss path.
   *
   * <p><b>{@code null} means "no replacement", not "remove".</b> The refresh
   * leg skips the apply and the stale entry keeps serving until its hard TTL:
   * a refresh that learned nothing must not turn a servable value into a miss.
   * A key that is gone for good resolves through the next foreground load
   * after the hard TTL expires.
   *
   * @param key the business key to reload; never {@code null}
   * @return the reloaded value, or {@code null} when no replacement should be
   *         applied
   */
  default @Nullable V reload(String key) {
    return load(key);
  }

  /**
   * Whether the engine may store a value it obtained on this loader's behalf.
   * Consulted at every write the engine performs for the loader:
   * <ul>
   *   <li>a foreground load or a background refresh, before the read path
   *       stores the returned value;</li>
   *   <li>Worker HOT warm-up and a peer {@code REFRESH} resolved through the
   *       cluster loader.</li>
   * </ul>
   *
   * <p>{@code false} still serves the value to the caller but skips the L1
   * store: the next read re-invokes the loader. Detection and Worker reporting
   * are unaffected — a rejected key still counts toward hot-key statistics.
   *
   * <p><b>Not a global cacheability switch.</b> An explicit {@code put} stores
   * the caller's value regardless of this predicate, and a raw-table write
   * rewrites an existing entry without re-consulting it. The filter covers
   * values the engine obtains on the loader's behalf — including a keep-warm
   * renewal, which consults it exactly like a foreground miss: a refusal there
   * abandons the renewal and leaves the resident value in place.
   *
   * <p><b>Key and value.</b> The key is the one this loader was invoked with, so
   * a per-key rule — "never store a page-size-one result", "only the tenant
   * partition this node owns" — is expressible here. Every call site already
   * holds that key: the read path passes the key it loaded, the warm path the
   * key it warmed, the sync dispatcher the key its event named.
   *
   * <p><b>Threading and cost.</b> Runs on whichever thread is about to store
   * the value: the read path's load thread, a decision listener thread, or a
   * key's ordered sync dispatcher. Implementations must be thread-safe, cheap,
   * non-blocking, side-effect free and independent of caller thread state —
   * this is a predicate, not a second data-source call. An exception thrown
   * here is treated as a refusal: it never escapes the engine, and the value
   * is not stored in L1.
   *
   * <p>Defaults to {@code true} (admit every value), so a loader implemented
   * as a lambda or method reference need not override it.
   *
   * @param key   the key the value was loaded for; never {@code null}
   * @param value the non-{@code null} value about to be stored
   * @return whether the engine may store it in L1
   */
  default boolean isCacheable(String key, V value) {
    return true;
  }

  /**
   * A loader that loads through {@code load} and admits through {@code isCacheable} — the
   * one-expression form of the anonymous class a caller otherwise writes to combine the two seams.
   *
   * <p>{@link #reload} stays the default (it delegates to {@code load}), because a caller that
   * supplies no reload seam has not distinguished the two.
   *
   * @param load        the foreground loader
   * @param isCacheable the admission predicate, receiving the key and the value
   * @param <V>         the value type
   * @return a loader combining both seams
   * @throws NullPointerException when either argument is {@code null}
   */
  static <V> CacheLoader<V> admitting(
    Function<? super String, ? extends @Nullable V> load,
    BiPredicate<? super String, ? super V> isCacheable
  ) {
    return reloading(load, load, isCacheable);
  }

  /**
   * A loader that loads through {@code load} and admits non-{@code null} values through
   * {@code isCacheable}; {@link #reload} delegates to {@code load}.
   *
   * @param load        the foreground loader
   * @param isCacheable the value-only admission predicate
   * @param <V>         the value type
   * @return a loader combining both seams
   * @throws NullPointerException when either argument is {@code null}
   */
  static <V> CacheLoader<V> admitting(
    Function<? super String, ? extends @Nullable V> load,
    Predicate<? super V> isCacheable
  ) {
    return reloading(load, load, isCacheable);
  }

  /**
   * A loader whose background refresh goes through {@code reload} while a foreground miss goes
   * through {@code load} — the two-seam form for a loader that must not replay the caller's
   * context on a refresh, and admits every value.
   *
   * @param load   the foreground loader
   * @param reload the background-refresh loader
   * @param <V>    the value type
   * @return a loader combining both seams and admitting every value
   * @throws NullPointerException when either argument is {@code null}
   */
  static <V> CacheLoader<V> reloading(
    Function<? super String, ? extends @Nullable V> load,
    Function<? super String, ? extends @Nullable V> reload
  ) {
    Objects.requireNonNull(load, "load");
    Objects.requireNonNull(reload, "reload");
    return new CacheLoader<>() {
      @Override
      public @Nullable V load(String key) {
        return load.apply(key);
      }

      @Override
      public @Nullable V reload(String key) {
        return reload.apply(key);
      }
    };
  }

  /**
   * A loader combining all three seams with a value-only admission predicate: foreground load,
   * background reload and {@code isCacheable} testing non-{@code null} values.
   *
   * @param load        the foreground loader
   * @param reload      the background-refresh loader
   * @param isCacheable the value-only admission predicate
   * @param <V>         the value type
   * @return a loader combining all three seams
   * @throws NullPointerException when any argument is {@code null}
   */
  static <V> CacheLoader<V> reloading(
    Function<? super String, ? extends @Nullable V> load,
    Function<? super String, ? extends @Nullable V> reload,
    Predicate<? super V> isCacheable
  ) {
    Objects.requireNonNull(isCacheable, "isCacheable");
    return reloading(load, reload, (key, value) -> value != null && isCacheable.test(value));
  }

  /**
   * A loader combining all three seams: foreground load, background reload and admission.
   *
   * <p><b>Three names, not one overloaded factory.</b> A single {@code of(load, second)} shape would
   * be ambiguous for an implicit lambda: {@code v -> true} is assignable both to a
   * {@code Function<String, V>} (with {@code V} inferred as {@code Boolean}) and to a
   * {@code BiPredicate<String, V>}, so javac would pick one seam for the caller. The name states
   * which seam was chosen.
   *
   * @param load        the foreground loader
   * @param reload      the background-refresh loader
   * @param isCacheable the admission predicate, receiving the key and the value (never
   *                    {@code null}: the two-seam form is {@link #reloading(Function, Function)})
   * @param <V>         the value type
   * @return a loader combining the three seams
   * @throws NullPointerException when any argument is {@code null}
   */
  static <V> CacheLoader<V> reloading(
    Function<? super String, ? extends @Nullable V> load,
    Function<? super String, ? extends @Nullable V> reload,
    BiPredicate<? super String, ? super V> isCacheable
  ) {
    Objects.requireNonNull(load, "load");
    Objects.requireNonNull(reload, "reload");
    Objects.requireNonNull(isCacheable, "isCacheable");
    return new CacheLoader<>() {
      @Override
      public @Nullable V load(String key) {
        return load.apply(key);
      }

      @Override
      public @Nullable V reload(String key) {
        return reload.apply(key);
      }

      @Override
      public boolean isCacheable(String key, V value) {
        return isCacheable.test(key, value);
      }
    };
  }

  /**
   * Adapts a key-free {@link Supplier} to the loader SPI: both {@code load} and {@code reload}
   * invoke {@code supplier.get()}, and {@code isCacheable} keeps its default ({@code true}).
   *
   * <p><b>When to use it.</b> A caller that already closed over its lookup argument — a controller
   * with an {@code id} in hand, a {@code Zeta#refresh} call, or a {@link io.github.hyshmily.zeta.heat.HeatPolicy}
   * whose key is the one it is handling — has a zero-argument value source, not a key-to-value
   * function. The facade's {@code Supplier} overloads ({@code get(key, reader)},
   * {@code refresh(key, reader)}, {@code warm().prewarm(key, supplier)},
   * {@code warm().renew(key, supplier)} and the matching {@link io.github.hyshmily.zeta.heat.HotContext}
   * methods) produce the same semantics through this adapter, so writing one or the other lands on
   * the same engine path, the same admission rule and the same background-refresh seam. The
   * foreground read path builds the adapter lazily on a miss or soft refresh, so a plain hit stays
   * allocation-free.
   *
   * <p><b>What it does not do.</b> The key passed to {@code load} or {@code reload} is ignored: the
   * supplier is already bound to one value. A source that needs the key, a per-key admission verdict
   * or a separate background-reload seam should implement {@link CacheLoader} directly or use
   * {@link #admitting} / {@link #reloading}.
   *
   * <p>Returning {@code null} from the supplier means "no value": nothing is stored and the next
   * read invokes the supplier again, exactly as a {@code null} from any loader.
   *
   * <pre>{@code
   * // Equivalent forms — the supplier overloads simply call this factory:
   * User user = zeta.get("users:42", () -> repo.findById(42L));
   * User same = zeta.get("users:42", CacheLoader.supplying(() -> repo.findById(42L)));
   *
   * // Reusable loader bound to one lookup argument:
   * CacheLoader<User> byId = CacheLoader.supplying(() -> repo.findById(42L));
   * zeta.get("users:42", byId);
   * zeta.refresh("users:42", byId, RefreshPolicy.synced());
   * }</pre>
   *
   * @param supplier the value source, invoked with no argument; may return {@code null}
   * @param <V>      the value type
   * @return a loader whose {@code load} and {@code reload} delegate to {@code supplier}
   * @throws NullPointerException when {@code supplier} is {@code null}
   */
  static <V> CacheLoader<V> supplying(Supplier<? extends @Nullable V> supplier) {
    Objects.requireNonNull(supplier, "supplier");
    return new CacheLoader<>() {
      @Override
      public @Nullable V load(String key) {
        return supplier.get();
      }
    };
  }

  /**
   * Adapts a key-free {@link Supplier} with a value-only admission predicate: both {@code load} and
   * {@code reload} invoke {@code supplier.get()}, and {@code isCacheable} tests non-null values
   * against {@code isCacheable}.
   *
   * @param supplier    the value source, invoked with no argument; may return {@code null}
   * @param isCacheable the value-only admission predicate
   * @param <V>         the value type
   * @return a loader combining the supplier and admission predicate
   * @throws NullPointerException when either argument is {@code null}
   */
  static <V> CacheLoader<V> supplying(Supplier<? extends @Nullable V> supplier, Predicate<? super V> isCacheable) {
    Objects.requireNonNull(supplier, "supplier");
    Objects.requireNonNull(isCacheable, "isCacheable");
    return new CacheLoader<>() {
      @Override
      public @Nullable V load(String key) {
        return supplier.get();
      }

      @Override
      public boolean isCacheable(String key, V value) {
        return value != null && isCacheable.test(value);
      }
    };
  }
}
