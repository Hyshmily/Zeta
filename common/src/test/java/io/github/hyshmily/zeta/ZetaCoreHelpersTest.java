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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.Scheduler;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.sync.DecisionPlaneSupport;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.util.CollectionSizing;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/** Tests for {@link ZetaCacheBuilder}, {@link ZetaSuppressedException}, {@link CollectionSizing}, and {@link DecisionPlaneSupport}. */
@ZetaUnitTest
class ZetaCoreHelpersTest {

  @Test
  @SuppressWarnings("unchecked")
  void cacheBuilderAdaptsRemovalAndEvictionListenersToEntryViewAndWiresHooks() {
    Caffeine<String, CacheEntry> caffeine = (Caffeine<String, CacheEntry>) (Caffeine<?, ?>) Caffeine.newBuilder()
      .maximumSize(1)
      .expireAfterWrite(Duration.ofMinutes(5))
      .recordStats();
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaCacheProperties());
    AtomicLong tickerCalls = new AtomicLong(1_000_000L);
    List<String> removals = new ArrayList<>();
    List<String> evictions = new ArrayList<>();

    new ZetaCacheBuilder(caffeine, ttlPolicy)
      .executor(Runnable::run)
      .scheduler(Scheduler.disabledScheduler())
      .ticker(tickerCalls::incrementAndGet)
      .removalListener((key, view, cause) -> removals.add(key + ":" + view.value() + ":" + cause))
      .evictionListener((key, view, cause) -> evictions.add(key + ":" + view.value() + ":" + cause));

    Cache<String, CacheEntry> cache = caffeine.build();
    cache.put("k1", CacheEntry.create("v1", 1L, 60_000L, 0L, 100_000L, Long.MAX_VALUE));
    cache.put("k2", CacheEntry.create("v2", 2L, 60_000L, 0L, 100_000L, Long.MAX_VALUE));
    assertThat(cache.get("k3", k -> CacheEntry.create("v3", 3L, 60_000L, 0L, 100_000L, Long.MAX_VALUE))).isNotNull();
    cache.cleanUp();
    cache.invalidate("k3");
    cache.cleanUp();

    assertThat(evictions).containsExactly("k1:v1:" + RemovalCause.SIZE, "k2:v2:" + RemovalCause.SIZE);
    assertThat(removals).contains("k3:v3:" + RemovalCause.EXPLICIT);
    assertThat(tickerCalls.get()).isGreaterThan(1_000_000L);
  }

  @Test
  @SuppressWarnings("unchecked")
  void cacheBuilderRejectsNullHooks() {
    Caffeine<String, CacheEntry> caffeine = (Caffeine<String, CacheEntry>) (Caffeine<?, ?>) Caffeine.newBuilder();
    ZetaCacheBuilder builder = new ZetaCacheBuilder(caffeine, new TtlPolicy(new ZetaCacheProperties()));
    assertThatThrownBy(() -> builder.removalListener(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> builder.evictionListener(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> builder.scheduler(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> builder.executor(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> builder.ticker(null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void suppressedExceptionExtendsRuntimeExceptionNotIllegalState() {
    ZetaSuppressedException ex = new ZetaSuppressedException("orders:1", ZetaSuppressedException.Reason.BREAKER_OPEN);
    assertThat(ex).isInstanceOf(RuntimeException.class).isNotInstanceOf(IllegalStateException.class);
    assertThat(ex.key()).isEqualTo("orders:1");
    assertThat(ex.reason()).isEqualTo(ZetaSuppressedException.Reason.BREAKER_OPEN);
    assertThat(ex.getMessage()).contains("BREAKER_OPEN").contains("orders:1");
  }

  @Test
  void collectionSizingMatchesExactCeilRule() {
    assertThat(CollectionSizing.capacity(0)).isZero();
    assertThat(CollectionSizing.capacity(1)).isEqualTo(2);
    assertThat(CollectionSizing.capacity(3)).isEqualTo(4);
    assertThat(CollectionSizing.capacity(12)).isEqualTo(16);
    assertThat(CollectionSizing.capacity(13)).isEqualTo(18);
  }

  @Test
  void decisionPlaneSupportContinuesAfterFailingHook() {
    List<String> called = new ArrayList<>();
    List<Runnable> hooks = List.of(
      () -> {
        called.add("first");
        throw new IllegalStateException("broken hook");
      },
      () -> called.add("second")
    );

    DecisionPlaneSupport.fireHooks(
      hooks,
      "HeatListener",
      "onHot",
      "users:1",
      Runnable::run,
      LoggerFactory.getLogger(ZetaCoreHelpersTest.class)
    );

    assertThat(called).containsExactly("first", "second");
  }
}
