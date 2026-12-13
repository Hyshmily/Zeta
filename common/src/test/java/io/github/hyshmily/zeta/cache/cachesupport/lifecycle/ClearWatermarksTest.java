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
package io.github.hyshmily.zeta.cache.cachesupport.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** The two clear watermarks stay independent: a prefix fold raises the write floor, never the sweep. */
class ClearWatermarksTest {

  private EntryLifecycle lifecycle;

  @BeforeEach
  void setUp() {
    lifecycle = new EntryLifecycle(Caffeine.newBuilder().maximumSize(16).build(), new ZetaProperties());
  }

  @Test
  @DisplayName("a saturated prefix table raises the write floor and leaves the swept stamp alone")
  void prefixFoldDoesNotClaimATableSweep() {
    for (int i = 1; i <= 70; i++) {
      lifecycle.recordPrefixClear("family" + i + ":", i * 10L);
    }

    assertThat(lifecycle.clearStamp()).as("folding prefixes walks no table, so no clear has been swept").isZero();
    assertThat(lifecycle.isPrefixClearCovered("orders:", 300L))
      .as("a folded prefix was never swept for that stamp")
      .isFalse();
    assertThat(lifecycle.staleAgainstInvalidation("orders:1", 300L))
      .as("the fold still refuses writes at or below it")
      .isTrue();
    assertThat(lifecycle.staleAgainstInvalidation("orders:1", 900L))
      .as("a write above the folded floor is admitted")
      .isFalse();
  }

  @Test
  @DisplayName("a real table clear below the folded floor still sweeps and advances the swept stamp")
  void aRealClearBelowTheFoldStillSweeps() {
    for (int i = 1; i <= 70; i++) {
      lifecycle.recordPrefixClear("family" + i + ":", i * 10L);
    }

    // The fold fires on the 65th prefix, so the floor is 650 and the swept stamp is still 0.
    assertThat(lifecycle.staleAgainstInvalidation("orders:1", 650L)).as("floor is the fold stamp").isTrue();

    assertThat(lifecycle.recordClear(50L)).as("the clear is not deduplicated away by the fold").isTrue();
    assertThat(lifecycle.clearStamp()).isEqualTo(50L);
    assertThat(lifecycle.recordClear(40L)).as("a clear already swept is deduplicated").isFalse();
    assertThat(lifecycle.staleAgainstInvalidation("orders:1", 650L))
      .as("the floor never regresses to the lower swept stamp")
      .isTrue();
  }

  @Test
  @DisplayName("a prefix clear below the folded floor is still recorded and swept")
  void aPrefixClearBelowTheFoldIsNotCovered() {
    for (int i = 1; i <= 70; i++) {
      lifecycle.recordPrefixClear("family" + i + ":", i * 10L);
    }

    assertThat(lifecycle.recordPrefixClear("orders:", 50L))
      .as("the folded prefix left no swept evidence for this family")
      .isTrue();
    assertThat(lifecycle.isPrefixClearCovered("orders:", 50L)).isTrue();
    assertThat(lifecycle.recordPrefixClear("orders:", 45L))
      .as("a stamp at or below the recorded prefix sweep is deduplicated")
      .isFalse();
    assertThat(lifecycle.staleAgainstInvalidation("orders:1", 60L))
      .as("the folded floor already refuses writes below it, whichever key")
      .isTrue();
  }

  @Test
  @DisplayName("the swept stamp is what an incoming clear is deduplicated against")
  void sweptStampIsTheDedupeContract() {
    assertThat(lifecycle.recordClear(100L)).isTrue();
    assertThat(lifecycle.clearStamp()).isEqualTo(100L);
    assertThat(lifecycle.recordClear(100L)).isFalse();
    assertThat(lifecycle.recordPrefixClear("orders:", 90L)).isFalse();
    assertThat(lifecycle.recordPrefixClear("orders:", 110L)).isTrue();
    assertThat(lifecycle.isPrefixClearCovered("orders:", 105L)).isTrue();
    assertThat(lifecycle.isPrefixClearCovered("users:", 105L)).isFalse();
    assertThat(lifecycle.clearStamp()).as("a prefix sweep is not a table sweep").isEqualTo(100L);
    // CacheEntry is only referenced so the raw-package import documents what an entry is here.
    assertThat((Class<?>) CacheEntry.class).isEqualTo(CacheEntry.class);
  }
}
