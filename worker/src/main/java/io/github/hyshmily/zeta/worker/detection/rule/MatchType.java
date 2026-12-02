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

import java.util.Objects;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;

/**
 * How a rule's pattern selects keys.
 *
 * <p>
 * Specificity is also the second sort key of a {@link RuleSet} (after
 * {@code priority}):
 * an exact rule outranks a namespace rule, which outranks a prefix rule, which
 * outranks a regex rule at the same priority.
 */
public enum MatchType {
  /** {@code key.equals(pattern)}. */
  EXACT(0),
  /**
   * Keys inside the annotation namespace: {@code pattern} followed by a
   * {@code ':'} or the U+0000 namespace delimiter. A key that merely starts
   * with the same characters — the sibling {@code users_profile:42} for the
   * pattern {@code users} — does not match.
   */
  NAMESPACE(1),
  /** {@code key.startsWith(pattern)}. */
  PREFIX(2),
  /** {@code pattern.matcher(key).matches()} — a whole-key match. */
  REGEX(3);

  private final int specificity;

  MatchType(int specificity) {
    this.specificity = specificity;
  }

  /**
   * Lower is more specific; used only as a deterministic tiebreak inside one
   * priority.
   */
  public int specificity() {
    return specificity;
  }

  /**
   * Tests one key against this rule's pattern.
   *
   * @param pattern the configured pattern; never {@code null}
   * @param regex   the compiled pattern for {@link #REGEX}, {@code null} for the
   *                other types
   * @param key     the cache key
   * @return {@code true} when the rule selects the key
   */
  public boolean matches(String pattern, @Nullable Pattern regex, String key) {
    return switch (this) {
      case EXACT -> key.equals(pattern);
      case NAMESPACE -> {
        int len = pattern.length();
        if (key.length() <= len || !key.startsWith(pattern)) {
          yield false;
        }
        char sep = key.charAt(len);
        yield sep == ':' || sep == '\u0000';
      }
      case PREFIX -> key.startsWith(pattern);
      case REGEX -> Objects.requireNonNull(regex, "regex").matcher(key).matches();
    };
  }
}
