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
package io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.util.Internal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * Per-key-pattern circuit-breaker shard map.
 *
 * <p>A single global breaker lets one sick data source silence every key:
 * {@code user} entries timing out on the DB open the breaker, and the healthy
 * {@code product} path degrades with them. This registry shards the breaker by the same rule the
 * key policy resolves by — one exact key, else the longest matching key pattern, else the
 * {@value #DEFAULT_BUCKET} bucket — so a failure domain trips only its own breaker and the shard a
 * key lands in can never disagree with the policy that governs it.
 *
 * <p>The policy's longest-prefix rule groups keys by the operator's declared failure domains
 * (design decisions: circuit breaker).
 *
 * <p>Bounds: at most {@code maxShards} live breakers (Caffeine size
 * eviction under its Window TinyLFU policy) plus 30-minute access expiry, so
 * an unbounded key space cannot grow this map. A shard owns no thread: its
 * window is clock-driven, so shard count costs no scheduling and eviction has
 * no lifecycle to tear down. Every shard reads the same live
 * {@link ZetaCircuitBreakerProperties}.
 *
 * <p>{@link #close()} drops the live shards — wire it as the bean destroy
 * method.
 */
@Internal
public final class CircuitBreakerRegistry implements AutoCloseable {

  /** Bucket for keys no policy pattern governs: the policy store's own default shard. */
  public static final String DEFAULT_BUCKET = KeyPolicyStore.DEFAULT_SHARD;

  private final CircuitBreaker.Spec spec;
  private final ZetaCircuitBreakerProperties config;
  private final @Nullable KeyPolicyStore policies;
  private final Cache<String, CircuitBreaker> breakers;

  /**
   * Sharded registry: one breaker per policy pattern, up to {@code maxShards}
   * ({@code ZetaCircuitBreakerProperties.MAX_SHARDS}).
   *
   * <p>The window validation and the exception-filter class resolution run once here, so a bad
   * window fails the context at startup and a pattern churn allocates shards without repeating
   * either.
   *
   * @param config      breaker configuration shared by every shard (never {@code null})
   * @param maxShards   live-breaker cap (positive; Caffeine size eviction past it)
   * @param policies    the key policy store whose longest-prefix rule decides the shard, or
   *                    {@code null} to put every key in the default bucket
   */
  public CircuitBreakerRegistry(ZetaCircuitBreakerProperties config, int maxShards, @Nullable KeyPolicyStore policies) {
    this.config = config;
    this.policies = policies;
    this.spec = new CircuitBreaker.Spec(config);
    this.breakers = Caffeine.newBuilder()
      .maximumSize(Math.max(1, maxShards))
      .expireAfterAccess(30, TimeUnit.MINUTES)
      .build();
  }

  /**
   * The breaker owning {@code cacheKey}'s shard (created on first use).
   *
   * @param cacheKey the cache key (may be {@code null} → default bucket)
   * @return the responsible breaker (never {@code null})
   */
  public CircuitBreaker breakerFor(@Nullable String cacheKey) {
    return breakerForShard(shardOf(cacheKey));
  }

  /**
   * The shard a key's breaker belongs to — the policy's own longest-prefix rule, so a caller that
   * must group keys by failure domain (a batch read dispatching one source call per shard) never
   * re-derives it and lets the two copies drift.
   *
   * @param cacheKey the cache key (may be {@code null} → {@link #DEFAULT_BUCKET})
   * @return the shard name (never {@code null})
   */
  public String shardOf(@Nullable String cacheKey) {
    if (cacheKey == null || policies == null) {
      return DEFAULT_BUCKET;
    }
    return policies.shardOf(cacheKey);
  }

  /**
   * The breaker owning one shard (created on first use). A caller that has already computed
   * {@link #shardOf(String)} for a group of keys asks once instead of once per key.
   *
   * @param shard the shard name from {@link #shardOf(String)}
   * @return the responsible breaker (never {@code null})
   */
  public CircuitBreaker breakerForShard(String shard) {
    return breakers.get(shard, prefix -> new CircuitBreaker(config, spec));
  }

  /**
   * Visits {@code keys} once per circuit-breaker shard, in first-seen shard order, without
   * allocating a grouping map when every key shares one shard.
   *
   * <p>A multi-shard batch runs {@code beforeMultiShard} once before the first group is visited.
   * The consumer receives the caller's collection untouched for a single-shard batch and a
   * first-seen-ordered list per shard otherwise.
   *
   * @param keys             the non-empty keys to group
   * @param shardOf          the shard rule
   * @param consumer         receives each shard and its keys
   * @param beforeMultiShard run once before dispatching a batch that spans shards, or {@code null}
   */
  public static void forEachShard(
    Collection<String> keys,
    Function<? super String, String> shardOf,
    BiConsumer<String, Collection<String>> consumer,
    @Nullable Runnable beforeMultiShard
  ) {
    Iterator<String> it = keys.iterator();
    String firstShard = shardOf.apply(it.next());
    int firstCount = 1;
    String diffKey = null;
    String diffShard = null;
    while (it.hasNext()) {
      String key = it.next();
      String shard = shardOf.apply(key);
      if (firstShard.equals(shard)) {
        firstCount++;
      } else {
        diffKey = key;
        diffShard = shard;
        break;
      }
    }
    if (diffShard == null) {
      consumer.accept(firstShard, keys);
      return;
    }
    if (beforeMultiShard != null) {
      beforeMultiShard.run();
    }
    Map<String, List<String>> keysPerShard = new LinkedHashMap<>();
    List<String> firstList = new ArrayList<>(firstCount);
    Iterator<String> prefixIt = keys.iterator();
    for (int i = 0; i < firstCount; i++) {
      firstList.add(prefixIt.next());
    }
    keysPerShard.put(firstShard, firstList);
    List<String> diffList = new ArrayList<>();
    diffList.add(diffKey);
    keysPerShard.put(diffShard, diffList);
    while (it.hasNext()) {
      String key = it.next();
      keysPerShard.computeIfAbsent(shardOf.apply(key), ignored -> new ArrayList<>()).add(key);
    }
    keysPerShard.forEach(consumer);
  }

  /**
   * Whether {@code cacheKey}'s breaker is currently open. Read-only: never
   * creates a breaker.
   *
   * @param cacheKey the cache key
   * @return {@code true} when the responsible breaker exists and is open
   */
  public boolean isOpen(String cacheKey) {
    if (!config.isEnabled()) {
      return false;
    }
    CircuitBreaker breaker = find(cacheKey);
    return breaker != null && breaker.isOpen();
  }

  /**
   * Whether {@code cacheKey}'s breaker is degrading loads: OPEN, or any HALF_OPEN episode. A
   * HALF_OPEN breaker still admits a probe, but a denied surplus probe or a failed probe serves
   * stale rather than throwing. Read-only: never creates a breaker.
   *
   * @param cacheKey the cache key
   * @return {@code true} when the responsible breaker exists and is in a degraded state
   */
  public boolean isDegraded(String cacheKey) {
    if (!config.isEnabled()) {
      return false;
    }
    CircuitBreaker breaker = find(cacheKey);
    return breaker != null && breaker.isDegraded();
  }

  private @Nullable CircuitBreaker find(String cacheKey) {
    return breakers.getIfPresent(shardOf(cacheKey));
  }

  /**
   * Whether any live breaker is degrading loads (the no-key aggregate behind the stall gauges).
   *
   * @return {@code true} when at least one shard is open or recovering
   */
  public boolean isAnyDegraded() {
    if (!config.isEnabled()) {
      return false;
    }
    for (CircuitBreaker breaker : breakers.asMap().values()) {
      if (breaker.isDegraded()) {
        return true;
      }
    }
    return false;
  }

  /**
   * Number of live shard breakers currently in the {@code OPEN} state, exposed by the
   * {@code circuitBreakerOpenShards} field of the {@code /actuator/zeta} endpoint. Read-only:
   * never creates a breaker, and reports {@code 0} while the breaker is disabled.
   *
   * @return the count of live shards whose breaker is open
   */
  public int openShardCount() {
    if (!config.isEnabled()) {
      return 0;
    }
    int open = 0;
    for (CircuitBreaker breaker : breakers.asMap().values()) {
      if (breaker.isOpen()) {
        open++;
      }
    }
    return open;
  }

  /**
   * Drops every live shard breaker. A breaker owns no thread, timer or
   * scheduler — its window is clock-driven — so clearing the map is the whole
   * of the release.
   */
  @Override
  public void close() {
    breakers.invalidateAll();
  }
}
