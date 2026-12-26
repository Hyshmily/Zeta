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
package io.github.hyshmily.zeta.policy;

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * One key pattern: a business key matched exactly, or a business-key prefix written with a trailing
 * {@code '*'}.
 *
 * <p><b>Two shapes, one syntax.</b> {@code "users:*"} means {@code key.startsWith("users:")}, and
 * {@code "home_banner"} means {@code key.equals("home_banner")}. The trailing-star form exists so a
 * YAML override ({@code zeta.warm.overrides}) and a programmatic registration
 * ({@link KeyPolicyRegistry#pattern(String, java.util.function.Consumer)}) spell one rule the same
 * way, and so a reader can tell "this rule covers a family" from "this rule covers one key" without
 * consulting the matcher.
 *
 * <p><b>Three refusals, all at parse time.</b> A middle wildcard ({@code "users:*:profile"}) and a
 * bare {@code "*"} are rejected: neither has a meaning this library implements, and a caller who
 * writes one means Glob or "every key" — silently matching nothing, or matching everything, is the
 * wrong answer to both. A blank pattern is rejected for the same reason. Every refusal throws
 * {@link IllegalArgumentException} while the declaration is being read, so a mistyped pattern fails
 * startup instead of producing a rule that never fires.
 *
 * <p><b>Prefixes overlap.</b> Flat keys have no delimiter discipline, so {@code "users:"} is a
 * prefix of {@code "users:vip:"}: both patterns can match one key. {@link KeyPattern#parse} does
 * not rank them; the registry that stores them orders its candidates longest-first, so the most
 * specific pattern wins (exact match &gt; longest prefix &gt; global default).
 *
 * <pre>{@code
 * KeyPattern family = KeyPattern.parse("users:*");
 * family.matches("users:42");      // true
 * family.matches("users:vip:1");   // true
 * family.matches("users");         // false (missing delimiter)
 *
 * KeyPattern exact = KeyPattern.parse("home_banner");
 * exact.matches("home_banner");    // true
 * exact.matches("home_banner_v2"); // false
 *
 * KeyPattern.parse("*");                // throws IllegalArgumentException
 * KeyPattern.parse("users:*:profile");  // throws IllegalArgumentException
 * }</pre>
 */
@Internal
public final class KeyPattern {

  /** {@code true} for a trailing-star pattern, {@code false} for an exact one. */
  private final boolean prefix;

  /** The text matched against the key ({@code "users:"}, or the whole key for an exact pattern). */
  private final String literal;

  /** The pattern exactly as the operator or configurer wrote it ({@code "users:*"}). */
  private final String raw;

  private KeyPattern(String raw, String literal, boolean prefix) {
    this.raw = raw;
    this.literal = literal;
    this.prefix = prefix;
  }

  /**
   * Parses one pattern: {@code "users:*"} for a prefix family, or an exact business key.
   *
   * @param pattern the configured pattern ({@code "users:*"} or an exact key)
   * @return the parsed pattern
   * @throws IllegalArgumentException when {@code pattern} is null, blank, a bare {@code "*"}, or
   *                                  carries a {@code '*'} anywhere but its last character
   */
  public static KeyPattern parse(String pattern) {
    if (CacheKeysPolicy.invalidCacheKey(pattern)) {
      throw new IllegalArgumentException("key pattern must not be null or blank");
    }
    int star = pattern.indexOf('*');
    if (star < 0) {
      return new KeyPattern(pattern, pattern, false);
    }
    if (star != pattern.length() - 1) {
      throw new IllegalArgumentException(
        "wildcard '*' is only allowed at the end of a pattern (e.g. \"users:*\"), got: " +
          CacheKeysPolicy.formatForLog(pattern)
      );
    }
    if (star == 0) {
      throw new IllegalArgumentException(
        "bare wildcard \"*\" is not allowed; configure global defaults under zeta.* instead"
      );
    }
    String literal = pattern.substring(0, star);
    if (literal.isBlank()) {
      throw new IllegalArgumentException("key pattern prefix must not be blank");
    }
    return new KeyPattern(pattern, literal, true);
  }

  /**
   * Returns the pattern exactly as written: {@code "users:*"} for a prefix family, or the exact
   * key. This is the spelling used in logs, error messages and YAML override names.
   *
   * @return the raw pattern text
   */
  public String raw() {
    return raw;
  }

  /**
   * Returns the literal matched against the key: {@code "users:"} for the prefix pattern
   * {@code "users:*"}, or the whole key for an exact pattern.
   *
   * @return the matched literal
   */
  public String literal() {
    return literal;
  }

  /**
   * Returns whether this pattern is a trailing-{@code '*'} prefix family rather than an exact key.
   *
   * @return {@code true} for a prefix pattern, {@code false} for an exact pattern
   */
  public boolean isPrefix() {
    return prefix;
  }

  /**
   * Whether this prefix pattern is {@code child}'s strict parent — the relation the freeze uses to
   * inherit a loader, a TTL and an undeclared trigger.
   *
   * <p><b>An exact key inherits too.</b> {@code "home:banner"} sits under {@code "home:*"} when the
   * operator declared one: a single-key rule that names only a TTL still wants the family's loader,
   * and refusing that would make a one-off override restate a value path it cannot express. A
   * prefix child additionally has to be strictly longer, so a pattern is never its own parent.
   *
   * @param child the pattern that may inherit from this one (never {@code null})
   * @return whether this pattern is {@code child}'s parent
   * @throws NullPointerException when {@code child} is {@code null}
   */
  public boolean isParentOf(KeyPattern child) {
    Objects.requireNonNull(child, "child");
    return (
      this.prefix &&
      (!child.prefix || this.literal.length() < child.literal.length()) &&
      child.literal.startsWith(this.literal)
    );
  }

  /**
   * Tests one key against this pattern: a prefix pattern answers {@code key.startsWith(literal)},
   * an exact pattern answers {@code key.equals(literal)}. The match is plain text with no
   * delimiter awareness, so {@code "users:*"} matches both {@code "users:42"} and
   * {@code "users:vip:1"}.
   *
   * @param key the business key (never {@code null})
   * @return whether this pattern selects the key
   * @throws NullPointerException when {@code key} is {@code null}
   */
  public boolean matches(String key) {
    Objects.requireNonNull(key, "key");
    return prefix ? key.startsWith(literal) : key.equals(literal);
  }

  /**
   * Two patterns are equal when their raw spelling and shape both match. An exact key
   * ({@code "users:"}) and a prefix family ({@code "users:*"}) have different shapes and spellings
   * and are therefore not equal.
   *
   * @param other the object to compare with
   * @return whether {@code other} is an equal pattern
   */
  @Override
  public boolean equals(@Nullable Object other) {
    return other instanceof KeyPattern pattern && prefix == pattern.prefix && raw.equals(pattern.raw);
  }

  @Override
  public int hashCode() {
    return 31 * raw.hashCode() + Boolean.hashCode(prefix);
  }

  @Override
  public String toString() {
    return raw;
  }
}
