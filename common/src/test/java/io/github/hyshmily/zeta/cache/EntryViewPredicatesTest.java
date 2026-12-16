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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.util.TimeSource;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** The derived states an {@link EntryView} answers without the caller composing two flags. */
class EntryViewPredicatesTest {

  private static final long NOW = TimeSource.monotonicMillis();

  @Test
  @DisplayName("a live entry inside its soft window is fresh and not stale")
  void freshEntry() {
    EntryView view = new EntryView("v", 1L, NOW + 1_000L, NOW + 5_000L, false, false);

    assertThat(view.isFresh()).isTrue();
    assertThat(view.isStale()).isFalse();
    assertThat(view.isLive()).isTrue();
    assertThat(view.softExpired()).isFalse();
    assertThat(view.hardExpired()).isFalse();
    assertThat(view.hasSoftTtl()).isTrue();
    assertThat(view.isPermanent()).isFalse();
    assertThat(view.remainingSoftMs()).isPositive();
    assertThat(view.remainingHardMs()).isPositive();
  }

  @Test
  @DisplayName("a live entry past its soft window is stale, not fresh")
  void staleEntry() {
    EntryView view = new EntryView("v", 1L, NOW - 1L, NOW + 5_000L, true, false);

    assertThat(view.isFresh()).isFalse();
    assertThat(view.isStale()).isTrue();
    assertThat(view.isLive()).isTrue();
    assertThat(view.softExpired()).isTrue();
    assertThat(view.hardExpired()).isFalse();
    assertThat(view.remainingSoftMs()).isZero();
    assertThat(view.remainingHardMs()).isPositive();
  }

  @Test
  @DisplayName("an entry past its hard deadline is neither fresh nor stale")
  void hardExpiredEntry() {
    EntryView view = new EntryView("v", 1L, NOW - 1L, NOW - 1L, true, true);

    assertThat(view.isFresh()).isFalse();
    assertThat(view.isStale()).isFalse();
    assertThat(view.isLive()).isFalse();
    assertThat(view.hardExpired()).isTrue();
    assertThat(view.remainingHardMs()).isZero();
  }

  @Test
  @DisplayName("a permanent entry never closes its hard window and hasSoftTtl tracks Long.MAX_VALUE")
  void permanentEntry() {
    EntryView view = new EntryView("v", 1L, Long.MAX_VALUE, Long.MAX_VALUE, false, false);

    assertThat(view.isPermanent()).isTrue();
    assertThat(view.hasSoftTtl()).isFalse();
    assertThat(view.isFresh()).isTrue();
    assertThat(view.remainingSoftMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(view.remainingHardMs()).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  @DisplayName("valueAs casts matching values, returns null on mismatch or null value, and rejects null type")
  void valueAsChecksTypeSafely() {
    EntryView view = new EntryView("v", 1L, NOW + 1_000L, NOW + 5_000L, false, false);
    EntryView empty = new EntryView(null, 1L, NOW + 1_000L, NOW + 5_000L, false, false);

    assertThat(view.valueAs(String.class)).isEqualTo("v");
    assertThat(view.valueAs(Integer.class)).isNull();
    assertThat(empty.valueAs(String.class)).isNull();
    assertThatThrownBy(() -> view.valueAs(null)).isInstanceOf(NullPointerException.class);
  }
}
