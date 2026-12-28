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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.regex.Pattern;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Tag;
import net.jqwik.api.constraints.AlphaChars;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.LongRange;
import net.jqwik.api.constraints.Size;
import net.jqwik.api.constraints.StringLength;

/** Property tests for {@link RuleSet} precedence, floor bounds, and fingerprint invariants. */
@Tag("unit")
class RuleSetPropertiesTest {

  private static final HotKeyRule DEFAULT = rule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, 100L);

  private static HotKeyRule rule(String id, MatchType type, String pattern, int priority, int order, long hotCount) {
    return new HotKeyRule(id, type, pattern, priority, order, hotCount, 0L, 0L, 60_000L, null);
  }

  /** At equal priority, EXACT outranks PREFIX and PREFIX outranks REGEX regardless of input order. */
  @Property
  void exactOutranksPrefixOutranksRegexAtEqualPriority(
    @ForAll @AlphaChars @StringLength(min = 2, max = 12) String key,
    @ForAll @IntRange(min = -1_000, max = 1_000) int priority,
    @ForAll long seed
  ) {
    String prefix = key.substring(0, key.length() - 1);
    HotKeyRule regex = rule("regex", MatchType.REGEX, "^" + Pattern.quote(key) + "$", priority, 0, 10L);
    HotKeyRule prefixRule = rule("prefix", MatchType.PREFIX, prefix, priority, 1, 10L);
    HotKeyRule exact = rule("exact", MatchType.EXACT, key, priority, 2, 10L);

    List<HotKeyRule> permuted = new ArrayList<>(List.of(regex, prefixRule, exact));
    Collections.shuffle(permuted, new Random(seed));
    assertThat(RuleSet.of(permuted, DEFAULT).resolve(key).id()).isEqualTo("exact");

    List<HotKeyRule> withoutExact = new ArrayList<>(List.of(regex, prefixRule));
    Collections.shuffle(withoutExact, new Random(seed));
    assertThat(RuleSet.of(withoutExact, DEFAULT).resolve(key).id()).isEqualTo("prefix");

    assertThat(RuleSet.of(List.of(regex), DEFAULT).resolve(key).id()).isEqualTo("regex");
  }

  /** Priority strictly dominates match specificity across all matcher types. */
  @Property
  void higherPriorityAlwaysBeatsLowerPriorityRegardlessOfMatchType(
    @ForAll @AlphaChars @StringLength(min = 1, max = 12) String key,
    @ForAll @IntRange(min = -1_000, max = 999) int lowPriority,
    @ForAll @IntRange(min = 1, max = 1_000) int boost
  ) {
    int highPriority = lowPriority + boost;
    HotKeyRule exact = rule("exact", MatchType.EXACT, key, lowPriority, 0, 10L);
    HotKeyRule regex = rule("regex", MatchType.REGEX, "^" + Pattern.quote(key) + "$", highPriority, 1, 10L);

    RuleSet set = RuleSet.of(List.of(exact, regex), DEFAULT);

    assertThat(set.resolve(key).id()).isEqualTo("regex");
  }

  /** minHotCount bounds default plus non-EXACT rules. */
  @Property
  void minHotCountExcludesExactRulesAndBoundsNonExactAndDefault(
    @ForAll @LongRange(min = 1, max = 10_000) long defaultHot,
    @ForAll @LongRange(min = 1, max = 10_000) long exactHot,
    @ForAll @LongRange(min = 1, max = 10_000) long prefixHot,
    @ForAll @LongRange(min = 1, max = 10_000) long regexHot
  ) {
    HotKeyRule fallback = rule("defaults", MatchType.REGEX, ".*", Integer.MIN_VALUE, -1, defaultHot);
    HotKeyRule exact = rule("exact", MatchType.EXACT, "k:1", 0, 0, exactHot);
    HotKeyRule prefix = rule("prefix", MatchType.PREFIX, "k:", 0, 1, prefixHot);
    HotKeyRule regex = rule("regex", MatchType.REGEX, "^x.*$", 0, 2, regexHot);

    RuleSet set = RuleSet.of(List.of(exact, prefix, regex), fallback);

    long expectedFloor = Math.min(defaultHot, Math.min(prefixHot, regexHot));
    assertThat(set.minHotCount()).isEqualTo(expectedFloor);
  }

  /** Hash is stable across input permutations and always 16 lowercase hex characters. */
  @Property
  void hashIsDeterministicAcrossInputPermutations(
    @ForAll @Size(min = 1, max = 6) List<@AlphaChars @StringLength(min = 1, max = 8) String> patterns,
    @ForAll long seed
  ) {
    List<HotKeyRule> rules = new ArrayList<>();
    for (int i = 0; i < patterns.size(); i++) {
      rules.add(rule("r" + i, MatchType.PREFIX, patterns.get(i), i, i, 10L + i));
    }
    List<HotKeyRule> shuffled = new ArrayList<>(rules);
    Collections.shuffle(shuffled, new Random(seed));

    RuleSet first = RuleSet.of(rules, DEFAULT);
    RuleSet second = RuleSet.of(shuffled, DEFAULT);

    assertThat(first.hash()).hasSize(16).matches("[0-9a-f]{16}");
    assertThat(second.hash()).isEqualTo(first.hash());
    assertThat(second.canonical()).isEqualTo(first.canonical());
  }

  /** Hash changes whenever a rule's effective priority or promotion threshold changes. */
  @Property
  void hashIsSensitiveToPriorityAndHotCount(
    @ForAll @AlphaChars @StringLength(min = 1, max = 10) String pattern,
    @ForAll @IntRange(min = -500, max = 500) int priority,
    @ForAll @LongRange(min = 1, max = 5_000) long hotCount
  ) {
    RuleSet base = RuleSet.of(List.of(rule("r", MatchType.PREFIX, pattern, priority, 0, hotCount)), DEFAULT);
    RuleSet changedPriority = RuleSet.of(
      List.of(rule("r", MatchType.PREFIX, pattern, priority + 1, 0, hotCount)),
      DEFAULT
    );
    RuleSet changedHotCount = RuleSet.of(
      List.of(rule("r", MatchType.PREFIX, pattern, priority, 0, hotCount + 1L)),
      DEFAULT
    );

    assertThat(changedPriority.hash()).isNotEqualTo(base.hash());
    assertThat(changedHotCount.hash()).isNotEqualTo(base.hash());
  }
}
