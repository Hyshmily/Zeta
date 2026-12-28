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
package io.github.hyshmily.zeta.worker.detection.rule;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Canonical hash stability, parameter sensitivity, and matcher/threshold discrimination for {@link RuleSet}. */
@ZetaUnitTest
class WorkerRuleSetHashAndPrecedenceTest {

  private static final HotKeyRule DEFAULT = expire("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100L);

  private static HotKeyRule expire(String id, MatchType type, String pattern, int priority, int order, long hotCount) {
    return new HotKeyRule(id, type, pattern, priority, order, hotCount, 0L, 0L, 60_000L, null);
  }

  private static HotKeyRule lowQps(
    String id,
    MatchType type,
    String pattern,
    int priority,
    int order,
    long hotCount,
    long coolCount,
    long lowQpsForMs,
    long checkIntervalMs
  ) {
    return new HotKeyRule(id, type, pattern, priority, order, hotCount, coolCount, lowQpsForMs, checkIntervalMs, null);
  }

  @Test
  void hashIsCanonicalAcrossInputOrderAndDeclarationOrder() {
    HotKeyRule exactA = expire("exact-a", MatchType.EXACT, "user:1", 0, 1, 5L);
    HotKeyRule prefixA = expire("prefix-a", MatchType.PREFIX, "user:", 0, 2, 10L);
    HotKeyRule regexA = expire("regex-a", MatchType.REGEX, "^order:[0-9]+$", 5, 3, 20L);

    HotKeyRule exactB = expire("exact-a", MatchType.EXACT, "user:1", 0, 99, 5L);
    HotKeyRule prefixB = expire("prefix-a", MatchType.PREFIX, "user:", 0, 50, 10L);
    HotKeyRule regexB = expire("regex-a", MatchType.REGEX, "^order:[0-9]+$", 5, 10, 20L);

    RuleSet first = RuleSet.of(List.of(prefixA, regexA, exactA), DEFAULT);
    RuleSet second = RuleSet.of(List.of(exactB, prefixB, regexB), DEFAULT);

    assertThat(first.hash()).hasSize(16).matches("[0-9a-f]{16}");
    assertThat(first.hash()).isEqualTo(RuleSet.fingerprint(first.canonical()));
    assertThat(second.hash()).isEqualTo(first.hash());
    assertThat(second.canonical()).isEqualTo(first.canonical());
  }

  @Test
  void hashDiscriminatesMatchTypeThresholdsAndCoolParameters() {
    RuleSet base = RuleSet.of(List.of(lowQps("r", MatchType.PREFIX, "user:", 0, 0, 10L, 2L, 1_000L, 100L)), DEFAULT);
    RuleSet exact = RuleSet.of(List.of(lowQps("r", MatchType.EXACT, "user:", 0, 0, 10L, 2L, 1_000L, 100L)), DEFAULT);
    RuleSet regex = RuleSet.of(List.of(lowQps("r", MatchType.REGEX, "user:", 0, 0, 10L, 2L, 1_000L, 100L)), DEFAULT);
    RuleSet hotChanged = RuleSet.of(
      List.of(lowQps("r", MatchType.PREFIX, "user:", 0, 0, 11L, 2L, 1_000L, 100L)),
      DEFAULT
    );
    RuleSet coolCountChanged = RuleSet.of(
      List.of(lowQps("r", MatchType.PREFIX, "user:", 0, 0, 10L, 3L, 1_000L, 100L)),
      DEFAULT
    );
    RuleSet dwellChanged = RuleSet.of(
      List.of(lowQps("r", MatchType.PREFIX, "user:", 0, 0, 10L, 2L, 2_000L, 100L)),
      DEFAULT
    );
    RuleSet intervalChanged = RuleSet.of(
      List.of(lowQps("r", MatchType.PREFIX, "user:", 0, 0, 10L, 2L, 1_000L, 200L)),
      DEFAULT
    );
    RuleSet expireMode = RuleSet.of(List.of(expire("r", MatchType.PREFIX, "user:", 0, 0, 10L)), DEFAULT);

    assertThat(
      List.of(
        base.hash(),
        exact.hash(),
        regex.hash(),
        hotChanged.hash(),
        coolCountChanged.hash(),
        dwellChanged.hash(),
        intervalChanged.hash(),
        expireMode.hash()
      )
    ).doesNotHaveDuplicates();
  }

  @Test
  void discriminatesMatchTypesAndSeparatesExactRulesFromGeneralFloor() {
    HotKeyRule exact = expire("exact", MatchType.EXACT, "item:1", 0, 0, 2L);
    HotKeyRule prefix = expire("prefix", MatchType.PREFIX, "item:", 0, 1, 20L);
    HotKeyRule regex = expire("regex", MatchType.REGEX, "^item:[0-9]+$", 0, 2, 50L);
    RuleSet set = RuleSet.of(List.of(regex, prefix, exact), DEFAULT);

    assertThat(set.minHotCount()).isEqualTo(20L);

    HotKeyRule resolvedExact = set.resolve("item:1");
    assertThat(resolvedExact.id()).isEqualTo("exact");
    assertThat(resolvedExact.eligible(1L)).isFalse();
    assertThat(resolvedExact.eligible(2L)).isTrue();

    HotKeyRule resolvedPrefix = set.resolve("item:12");
    assertThat(resolvedPrefix.id()).isEqualTo("prefix");
    assertThat(resolvedPrefix.eligible(19L)).isFalse();
    assertThat(resolvedPrefix.eligible(20L)).isTrue();

    assertThat(set.resolve("other").id()).isEqualTo("defaults");
  }
}
