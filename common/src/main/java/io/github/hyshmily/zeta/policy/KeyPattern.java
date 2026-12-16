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
import java.util.Objects;

/**
 * One key pattern: a business key matched exactly, or a business-key prefix written with a trailing
 * {@code '*'}.
 *
 * <p><b>Two shapes, one syntax.</b> {@code "users:*"} means {@code key.startsWith("users:")}, and
 * {@code "home_banner"} means {@code key.equals("home_banner")}. The trailing-star form exists so a
 * YAML override ({@code zeta.local.warm.overrides}) and a programmatic registration
 * ({@link WarmRegistry#pattern(String, java.util.function.Consumer)}) spell one rule the same way, and so a reader can tell
 * "this rule covers a family" from "this rule covers one key" without consulting the matcher.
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
 *
 * @param raw     the pattern exactly as the operator or configurer wrote it ({@code "users:*"})
 * @param literal the text matched against the key ({@code "users:"}, or the whole key for an exact
 *                pattern)
 * @param prefix  {@code true} for a trailing-star pattern, {@code false} for an exact one
 */
public record KeyPattern(String raw, String literal, boolean prefix) {
  /**
   * Validates the structural invariant between {@code raw}, {@code literal}, and {@code prefix} so
   * direct record construction cannot bypass {@link #parse(String)}.
   */
  public KeyPattern {
    if (CacheKeysPolicy.invalidCacheKey(raw) || CacheKeysPolicy.invalidCacheKey(literal)) {
      throw new IllegalArgumentException("key pattern must not be null or blank");
    }
    boolean matchesShape = prefix
      ? raw.length() == literal.length() + 1 && raw.endsWith("*") && raw.startsWith(literal)
      : raw.equals(literal);
    if (!matchesShape || literal.indexOf('*') >= 0) {
      throw new IllegalArgumentException(
        "invalid key pattern '" + CacheKeysPolicy.formatForLog(raw) + "'; use KeyPattern.parse(String)"
      );
    }
  }

  /**
   * Parses one pattern.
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
        "bare wildcard \"*\" is not allowed; configure global defaults under zeta.local.* instead"
      );
    }
    String literal = pattern.substring(0, star);
    if (literal.isBlank()) {
      throw new IllegalArgumentException("key pattern prefix must not be blank");
    }
    return new KeyPattern(pattern, literal, true);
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
   * Tests one key against this pattern.
   *
   * @param key the business key (never {@code null})
   * @return whether this pattern selects the key
   * @throws NullPointerException when {@code key} is {@code null}
   */
  public boolean matches(String key) {
    Objects.requireNonNull(key, "key");
    return prefix ? key.startsWith(literal) : key.equals(literal);
  }

  @Override
  public String toString() {
    return raw;
  }
}
