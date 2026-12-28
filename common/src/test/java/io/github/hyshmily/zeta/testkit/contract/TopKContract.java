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
package io.github.hyshmily.zeta.testkit.contract;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.AddResult;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Reusable contract tests for {@link TopK} implementations. */
public interface TopKContract {
  /** Creates a fresh {@link TopK} instance tracking at most {@code k} keys with admission floor {@code minCount}. */
  TopK createTopK(int k, int minCount);

  @Test
  default void recallsHeavyHitter() {
    TopK topK = createTopK(5, 5);
    for (int i = 0; i < 10; i++) {
      topK.addDirect("cold:" + i, 1L);
    }
    topK.addDirect("hot:key", 50L);

    assertThat(topK.contains("hot:key")).isTrue();
    List<Item> top = topK.listTopN(1);
    assertThat(top).hasSize(1);
    assertThat(top.get(0).key()).isEqualTo("hot:key");
  }

  @Test
  default void respectsCapacityBound() {
    int capacity = 5;
    TopK topK = createTopK(capacity, 1);
    for (int i = 0; i < 50; i++) {
      topK.addDirect("k:" + i, 10L);
    }

    assertThat(topK.estimatedSize()).isLessThanOrEqualTo(capacity);
    assertThat(topK.list().size()).isLessThanOrEqualTo(capacity);
    assertThat(topK.listTopN(3).size()).isLessThanOrEqualTo(3);
  }

  @Test
  default void reportsNonNegativeEstimatesAndSortedList() {
    TopK topK = createTopK(10, 1);
    topK.addDirect("a", 5L);
    topK.addDirect("b", 25L);
    topK.addDirect("c", 15L);

    assertThat(topK.total()).isNotNegative();
    assertThat(topK.estimatedSize()).isNotNegative();
    List<Item> items = topK.list();
    long previous = Long.MAX_VALUE;
    for (Item item : items) {
      assertThat(item.count()).isNotNegative().isLessThanOrEqualTo(previous);
      previous = item.count();
    }
  }

  @Test
  default void ignoresNonPositiveDelta() {
    TopK topK = createTopK(5, 1);
    topK.addDirect("zero", 0L);
    topK.addDirect("negative", -5L);

    assertThat(topK.contains("zero")).isFalse();
    assertThat(topK.contains("negative")).isFalse();
    assertThat(topK.total()).isZero();
  }

  @Test
  default void fadingPreservesNonNegativeInvariants() {
    TopK topK = createTopK(5, 2);
    topK.addDirect("a", 10L);
    topK.addDirect("b", 20L);
    topK.fading();

    assertThat(topK.total()).isNotNegative();
    assertThat(topK.estimatedSize()).isNotNegative();
    for (Item item : topK.list()) {
      assertThat(item.count()).isNotNegative();
    }
  }

  @Test
  default void blankKeyIsRejectedOrPreservesInvariants() {
    int capacity = 5;
    TopK topK = createTopK(capacity, 1);
    try {
      AddResult result = topK.addDirect("   ", 1L);
      assertThat(result).isNotNull();
      assertThat(topK.estimatedSize()).isLessThanOrEqualTo(capacity);
      assertThat(topK.total()).isNotNegative();
    } catch (IllegalArgumentException ignored) {
      assertThat(topK.estimatedSize()).isLessThanOrEqualTo(capacity);
    }
  }
}
