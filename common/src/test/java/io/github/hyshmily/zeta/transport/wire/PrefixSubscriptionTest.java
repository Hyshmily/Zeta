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
package io.github.hyshmily.zeta.transport.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Pins canonical prefix minimization, binary-search matching, two-way prefix overlap, and union semantics. */
@ZetaUnitTest
class PrefixSubscriptionTest {

  @Test
  void minimizesSortsAndDeduplicatesPrefixes() {
    PrefixSubscription sub = PrefixSubscription.of("users:vip:", "orders:", "users:", "users:", "catalog:");

    assertThat(sub.isWildcard()).isFalse();
    assertThat(sub.isEmpty()).isFalse();
    assertThat(sub.prefixes()).containsExactly("catalog:", "orders:", "users:");
    assertThat(sub).isEqualTo(PrefixSubscription.of("users:", "catalog:", "orders:"));
    assertThat(sub.hashCode()).isEqualTo(PrefixSubscription.of("users:", "catalog:", "orders:").hashCode());
  }

  @Test
  void emptyAndWildcardSpecialCases() {
    assertThat(PrefixSubscription.of()).isSameAs(PrefixSubscription.NONE);
    assertThat(PrefixSubscription.of(List.of())).isSameAs(PrefixSubscription.NONE);
    assertThat(PrefixSubscription.NONE.isEmpty()).isTrue();
    assertThat(PrefixSubscription.NONE.matchesKey("orders:1")).isFalse();
    assertThat(PrefixSubscription.NONE.matchesPrefix("orders:")).isFalse();
    assertThat(PrefixSubscription.NONE.matchedPrefix("orders:1")).isNull();

    assertThat(PrefixSubscription.of("orders:", "*")).isSameAs(PrefixSubscription.WILDCARD);
    assertThat(PrefixSubscription.WILDCARD.isWildcard()).isTrue();
    assertThat(PrefixSubscription.WILDCARD.matchesKey("anything")).isTrue();
    assertThat(PrefixSubscription.WILDCARD.matchesPrefix("any:")).isTrue();
    assertThat(PrefixSubscription.WILDCARD.matchedPrefix("anything")).isNull();
  }

  @Test
  void matchesKeyAndTwoWayPrefixOverlapAreExact() {
    PrefixSubscription sub = PrefixSubscription.of("orders:v1:", "users:");

    assertThat(sub.matchesKey("orders:v1:42")).isTrue();
    assertThat(sub.matchedPrefix("orders:v1:42")).isEqualTo("orders:v1:");
    assertThat(sub.matchesKey("orders:v1:")).isTrue();
    assertThat(sub.matchesKey("orders:v2:42")).isFalse();
    assertThat(sub.matchesKey("order")).isFalse();
    assertThat(sub.matchedPrefix("users:9")).isEqualTo("users:");

    assertThat(sub.matchesPrefix("orders:")).isTrue();
    assertThat(sub.matchesPrefix("orders:v1:")).isTrue();
    assertThat(sub.matchesPrefix("orders:v1:vip:")).isTrue();
    assertThat(sub.matchesPrefix("orders:v2:")).isFalse();
    assertThat(sub.matchesPrefix("billing:")).isFalse();
    assertThat(sub.matchesPrefix("u")).isTrue();
  }

  @Test
  void unionMergesAndMinimizesWithoutMutatingInputs() {
    PrefixSubscription a = PrefixSubscription.of("orders:v1:", "users:");
    PrefixSubscription b = PrefixSubscription.of("orders:", "billing:");

    assertThat(a.union(b).prefixes()).containsExactly("billing:", "orders:", "users:");
    assertThat(b.union(a)).isEqualTo(a.union(b));
    assertThat(a.union(PrefixSubscription.WILDCARD)).isSameAs(PrefixSubscription.WILDCARD);
    assertThat(a.union(PrefixSubscription.NONE)).isSameAs(a);
    assertThat(PrefixSubscription.NONE.union(a)).isSameAs(a);
    assertThat(a.union(PrefixSubscription.of("users:profile:"))).isSameAs(a);
  }

  @Test
  void validationRejectsEmbeddedWildcardWithActionableHint() {
    assertThat(PrefixSubscription.isValidEntry("*")).isTrue();
    assertThat(PrefixSubscription.isValidEntry("orders:")).isTrue();
    assertThat(PrefixSubscription.isValidEntry("orders:*")).isFalse();
    assertThat(PrefixSubscription.isValidEntry(" ")).isFalse();
    assertThat(PrefixSubscription.isValidEntry(null)).isFalse();

    assertThatThrownBy(() -> PrefixSubscription.requireValidEntry("orders:*"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("orders:")
      .hasMessageContaining("orders:*")
      .hasMessageContaining("'*'");
  }
}
