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
package io.github.hyshmily.zeta.sync.local;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Pins the prefix a {@link SyncPolicy} sees: flat keys, so reachability is textual containment. */
@DisplayName("sync event prefix")
@ZetaUnitTest
class SyncEventTest {

  private static SyncEvent keyEvent(String key) {
    return new SyncEvent(key, SyncType.REFRESH, 1L, 1L);
  }

  private static SyncEvent prefixClear(String prefix) {
    return new SyncEvent(prefix, SyncType.INVALIDATE_PREFIX, 2L, 2L);
  }

  @Test
  void key_shouldCarryTheBusinessKeyVerbatim() {
    assertThat(keyEvent("users:42").key()).isEqualTo("users:42");
    assertThat(prefixClear("users:").key()).isEqualTo("users:");
    assertThat(prefixClear("users:").prefix()).isEqualTo("users:");
    assertThat(keyEvent("users:42").prefix()).isNull();
  }

  @Test
  void isRefresh_shouldCoverRefreshOnly() {
    assertThat(keyEvent("users:42").isRefresh()).isTrue();
    assertThat(new SyncEvent("users:42", SyncType.INVALIDATE, 1L, 1L).isRefresh()).isFalse();
  }

  @Test
  void affectsPrefix_shouldMatchAKeyUnderThatPrefixOnly() {
    assertThat(keyEvent("users:42").affectsPrefix("users:")).isTrue();
    assertThat(keyEvent("orders:1").affectsPrefix("users:")).isFalse();
    // No boundary is invented: the caller owns the separator.
    assertThat(keyEvent("users:42").affectsPrefix("user")).isTrue();
    assertThat(new SyncEvent("users_audit:1", SyncType.REFRESH, 1L, 1L).affectsPrefix("users:")).isFalse();
  }

  @Test
  void affectsPrefix_shouldTreatATableWideClearAsAffectingEveryPrefix() {
    SyncEvent clear = new SyncEvent(null, SyncType.INVALIDATE_ALL, 3L, 3L);

    assertThat(clear.affectsPrefix("users:")).isTrue();
    assertThat(clear.affectsPrefix("orders:")).isTrue();
  }

  @Test
  void affectsPrefix_shouldRangeOverAPrefixClearInBothDirections() {
    // The clear reaches into the queried family...
    assertThat(prefixClear("users:").affectsPrefix("users:42")).isTrue();
    // ...and stops short of it, sweeping the family from its start.
    assertThat(prefixClear("users").affectsPrefix("users:42")).isTrue();
    assertThat(prefixClear("orders:").affectsPrefix("users:")).isFalse();
  }

  @Test
  void affectsPrefix_shouldOverlapTwoPrefixesInEitherDirection() {
    // Flat keys have no mutually exclusive prefixes, so "users:" and "users:vip:" overlap both ways.
    assertThat(prefixClear("users:").affectsPrefix("users:vip:")).isTrue();
    assertThat(prefixClear("users:vip:").affectsPrefix("users:")).isTrue();
    // A sibling family with the same stem is outside both.
    assertThat(prefixClear("users:").affectsPrefix("users2:")).isFalse();
    assertThat(prefixClear("users2:").affectsPrefix("users:")).isFalse();
  }

  @Test
  void affectsPrefix_shouldRejectAnAbsentOrBlankPrefix() {
    assertThatThrownBy(() -> keyEvent("users:42").affectsPrefix(" ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> keyEvent("users:42").affectsPrefix(null)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void constructor_shouldEnforceKeyAndVersionBoundaryInvariants() {
    assertThatThrownBy(() -> new SyncEvent("users:42", SyncType.REFRESH, 0L, 0L)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> new SyncEvent("   ", SyncType.INVALIDATE_PREFIX, 1L, 0L)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> new SyncEvent("", SyncType.INVALIDATE, 1L, 0L)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> new SyncEvent("users:", SyncType.INVALIDATE_ALL, 1L, 0L)).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void stripPrefix_shouldReturnSuffixOrNullAndValidatePrefixEvenForTableWideClear() {
    assertThat(keyEvent("users:42").stripPrefix("users:")).isEqualTo("42");
    assertThat(keyEvent("users:42").stripPrefix("orders:")).isNull();
    assertThat(keyEvent("users_audit:1").stripPrefix("users:")).isNull();
    assertThat(prefixClear("users:vip:").stripPrefix("users:")).isNull();

    SyncEvent clearAll = new SyncEvent(null, SyncType.INVALIDATE_ALL, 3L, 3L);
    assertThat(clearAll.stripPrefix("users:")).isNull();
    assertThatThrownBy(() -> clearAll.stripPrefix(" ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> clearAll.stripPrefix(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> keyEvent("users:42").stripPrefix(" ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> keyEvent("users:42").stripPrefix(null)).isInstanceOf(IllegalArgumentException.class);
  }
}
