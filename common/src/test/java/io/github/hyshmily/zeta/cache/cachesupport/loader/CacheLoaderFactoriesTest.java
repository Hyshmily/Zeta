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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** The static loader factories on {@link CacheLoader} and {@link BatchCacheLoader}. */
@ZetaUnitTest
class CacheLoaderFactoriesTest {

  @Test
  @DisplayName("admitting keeps load as the reload seam and applies the keyed predicate to admission")
  void admittingCombinesLoadAndAdmission() {
    CacheLoader<String> loader = CacheLoader.admitting(
      key -> "v-" + key,
      (key, value) -> key.equals("a") && value.startsWith("v-")
    );

    assertThat(loader.load("a")).isEqualTo("v-a");
    assertThat(loader.reload("a")).as("no reload seam declared, so reload is load").isEqualTo("v-a");
    assertThat(loader.isCacheable("a", "v-a")).isTrue();
    assertThat(loader.isCacheable("b", "v-b")).as("the predicate reads the key, not only the value").isFalse();
    assertThat(loader.isCacheable("a", "other")).isFalse();
  }

  @Test
  @DisplayName("value-only admitting ignores null values, delegates reload to load, and checks predicate")
  void valueOnlyAdmittingRejectsNullValues() {
    CacheLoader<String> loader = CacheLoader.admitting(key -> "v-" + key, value -> value.startsWith("v-"));

    assertThat(loader.load("a")).isEqualTo("v-a");
    assertThat(loader.reload("a")).isEqualTo("v-a");
    assertThat(loader.isCacheable("a", "v-a")).isTrue();
    assertThat(loader.isCacheable("a", "other")).isFalse();
    assertThat(loader.isCacheable("a", null)).as("null values are never admitted").isFalse();
  }

  @Test
  @DisplayName("reloading keeps the two seams apart and admits everything by default")
  void reloadingCombinesBothSeams() {
    CacheLoader<String> loader = CacheLoader.reloading(key -> "load-" + key, key -> "reload-" + key);

    assertThat(loader.load("a")).isEqualTo("load-a");
    assertThat(loader.reload("a")).isEqualTo("reload-a");
    assertThat(loader.isCacheable("a", "anything")).isTrue();
  }

  @Test
  @DisplayName("reloading with an admission predicate combines all three seams")
  void reloadingCombinesAllThreeSeams() {
    CacheLoader<String> loader = CacheLoader.reloading(
      key -> "load-" + key,
      key -> "reload-" + key,
      (key, value) -> value.startsWith("reload-")
    );

    assertThat(loader.load("a")).isEqualTo("load-a");
    assertThat(loader.reload("a")).isEqualTo("reload-a");
    assertThat(loader.isCacheable("a", "load-a")).isFalse();
    assertThat(loader.isCacheable("a", "reload-a")).isTrue();
  }

  @Test
  @DisplayName("supplying adapts a key-free supplier to both load and reload and admits everything")
  void supplyingAdaptsAKeyFreeSupplier() {
    AtomicInteger calls = new AtomicInteger();
    CacheLoader<String> loader = CacheLoader.supplying(() -> "v-" + calls.incrementAndGet());

    assertThat(loader.load("a")).isEqualTo("v-1");
    assertThat(loader.reload("ignored")).as("reload still runs the same supplier").isEqualTo("v-2");
    assertThat(loader.isCacheable("a", "v-1")).as("default admission admits every non-null value").isTrue();
    assertThat(loader.load("a")).isEqualTo("v-3");
  }

  @Test
  @DisplayName("supplying with a predicate checks non-null values and never admits null")
  void supplyingWithPredicateRejectsNullValues() {
    AtomicInteger calls = new AtomicInteger();
    CacheLoader<String> loader = CacheLoader.supplying(
      () -> "v-" + calls.incrementAndGet(),
      value -> value.endsWith("-1")
    );

    assertThat(loader.load("a")).isEqualTo("v-1");
    assertThat(loader.reload("ignored")).isEqualTo("v-2");
    assertThat(loader.isCacheable("a", "v-1")).isTrue();
    assertThat(loader.isCacheable("a", "v-2")).isFalse();
    assertThat(loader.isCacheable("a", null)).as("null values are never admitted").isFalse();
  }

  @Test
  @DisplayName("a null seam is rejected at the factory, not at the first load")
  void nullSeamsAreRejected() {
    assertThatThrownBy(() -> CacheLoader.admitting(null, (key, value) -> true)).isInstanceOf(
      NullPointerException.class
    );
    assertThatThrownBy(() -> CacheLoader.admitting(null, (Predicate<String>) value -> true)).isInstanceOf(
      NullPointerException.class
    );
    assertThatThrownBy(() -> CacheLoader.<String>admitting(key -> key, (Predicate<String>) null)).isInstanceOf(
      NullPointerException.class
    );
    assertThatThrownBy(() -> CacheLoader.reloading(key -> key, null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> CacheLoader.reloading(key -> key, key -> key, (Predicate<String>) null))
      .as("the three-seam form takes a real predicate, not a null shortcut")
      .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> CacheLoader.supplying(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> CacheLoader.supplying(null, value -> true)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> CacheLoader.supplying(() -> "v", null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  @DisplayName("batch admitting keeps loadBatch as reloadBatch and applies per-key admission")
  void batchAdmittingCombinesLoadAndAdmission() {
    BatchCacheLoader<String> loader = BatchCacheLoader.admitting(
      keys -> Map.of("a", "v-a", "b", "v-b"),
      (key, value) -> key.equals("a") && value.startsWith("v-")
    );

    assertThat(loader.loadBatch(Set.of("a"))).containsEntry("a", "v-a");
    assertThat(loader.reloadBatch(Set.of("a"))).containsEntry("a", "v-a");
    assertThat(loader.isCacheable("a", "v-a")).isTrue();
    assertThat(loader.isCacheable("b", "v-b")).isFalse();
  }

  @Test
  @DisplayName("batch value-only admitting filters on value while keeping loadBatch as reloadBatch")
  void batchValueOnlyAdmittingChecksValuePredicate() {
    BatchCacheLoader<String> loader = BatchCacheLoader.admitting(
      keys -> Map.of("a", "v-a", "b", "skip"),
      value -> value.startsWith("v-")
    );

    assertThat(loader.loadBatch(Set.of("a"))).containsEntry("a", "v-a");
    assertThat(loader.reloadBatch(Set.of("a"))).containsEntry("a", "v-a");
    assertThat(loader.isCacheable("a", "v-a")).isTrue();
    assertThat(loader.isCacheable("b", "skip")).isFalse();
  }

  @Test
  @DisplayName("batch reloading separates loadBatch and reloadBatch and wires optional admission")
  void batchReloadingCombinesAllSeams() {
    BatchCacheLoader<String> twoSeam = BatchCacheLoader.reloading(
      keys -> Map.of("a", "load-a"),
      keys -> Map.of("a", "reload-a")
    );
    BatchCacheLoader<String> threeSeam = BatchCacheLoader.reloading(
      keys -> Map.of("a", "load-a"),
      keys -> Map.of("a", "reload-a"),
      (key, value) -> value.startsWith("reload-")
    );

    assertThat(twoSeam.loadBatch(Set.of("a"))).containsEntry("a", "load-a");
    assertThat(twoSeam.reloadBatch(Set.of("a"))).containsEntry("a", "reload-a");
    assertThat(twoSeam.isCacheable("a", "anything")).isTrue();
    assertThat(threeSeam.isCacheable("a", "load-a")).isFalse();
    assertThat(threeSeam.isCacheable("a", "reload-a")).isTrue();
  }

  @Test
  @DisplayName("batch factories reject null seams at construction")
  void batchNullSeamsAreRejected() {
    assertThatThrownBy(() -> BatchCacheLoader.admitting(null, (key, value) -> true)).isInstanceOf(
      NullPointerException.class
    );
    assertThatThrownBy(() -> BatchCacheLoader.admitting(null, (Predicate<String>) value -> true)).isInstanceOf(
      NullPointerException.class
    );
    assertThatThrownBy(() -> BatchCacheLoader.admitting(keys -> Map.of(), (Predicate<String>) null)).isInstanceOf(
      NullPointerException.class
    );
    assertThatThrownBy(() -> BatchCacheLoader.reloading(keys -> Map.of(), null)).isInstanceOf(
      NullPointerException.class
    );
    assertThatThrownBy(() ->
      BatchCacheLoader.reloading(keys -> Map.of(), keys -> Map.of(), (Predicate<String>) null)
    ).isInstanceOf(NullPointerException.class);
  }
}
