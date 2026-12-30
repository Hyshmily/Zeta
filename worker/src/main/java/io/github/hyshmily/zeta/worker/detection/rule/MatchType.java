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
 * <p>Specificity is the second sort key of a {@link RuleSet} (after {@code priority}): an exact
 * rule outranks a prefix rule, which outranks a regex rule at the same priority.
 */
public enum MatchType {
  /** {@code key.equals(pattern)}. */
  EXACT(0),
  /** {@code key.startsWith(pattern)}. */
  PREFIX(1),
  /** {@code pattern.matcher(key).matches()} — a whole-key match. */
  REGEX(2);

  private static final String REGEX_PREFIX = "regex:";

  private final int specificity;

  /** Parsed {@code match} expression pairing matcher type with its normalized pattern. */
  public record Parsed(MatchType type, String pattern) {}

  MatchType(int specificity) {
    this.specificity = specificity;
  }

  /** Lower is more specific; used as a deterministic tiebreak inside one priority. */
  public int specificity() {
    return specificity;
  }

  /**
   * Parses the unified match grammar: {@code regex:<pattern>} selects {@link #REGEX},
   * {@code <prefix>*} (single trailing {@code *}) selects {@link #PREFIX}, and anything else
   * selects {@link #EXACT}.
   *
   * @param rawMatch raw match expression
   * @return parsed match type and normalized pattern
   * @throws IllegalArgumentException when {@code rawMatch}, the regex source, or the prefix is blank
   */
  public static Parsed parse(@Nullable String rawMatch) {
    if (rawMatch == null || rawMatch.isBlank()) {
      throw new IllegalArgumentException("blank match");
    }
    if (rawMatch.startsWith(REGEX_PREFIX)) {
      String pattern = rawMatch.substring(REGEX_PREFIX.length());
      if (pattern.isBlank()) {
        throw new IllegalArgumentException("blank regex match");
      }
      return new Parsed(REGEX, pattern);
    }
    if (rawMatch.endsWith("*") && rawMatch.indexOf('*') == rawMatch.length() - 1) {
      String prefix = rawMatch.substring(0, rawMatch.length() - 1);
      if (prefix.isBlank()) {
        throw new IllegalArgumentException("blank prefix match '*'");
      }
      return new Parsed(PREFIX, prefix);
    }
    return new Parsed(EXACT, rawMatch);
  }

  /**
   * Tests one key against this rule's pattern.
   *
   * @param pattern the configured pattern; never {@code null}
   * @param regex   the compiled pattern (must be non-null for {@link #REGEX}; {@code null} for
   *                other types)
   * @param key     the cache key
   * @return {@code true} when the rule selects the key
   */
  public boolean matches(String pattern, @Nullable Pattern regex, String key) {
    return switch (this) {
      case EXACT -> key.equals(pattern);
      case PREFIX -> key.startsWith(pattern);
      case REGEX -> Objects.requireNonNull(regex, "regex must not be null for REGEX").matcher(key).matches();
    };
  }
}
