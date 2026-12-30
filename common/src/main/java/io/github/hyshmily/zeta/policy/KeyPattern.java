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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * One key pattern: an exact business key, a trailing-{@code '*'} prefix family, or a flat-key
 * template ({@code "catalog:{0}:{1}"}, {@code "users:{id}:profile"}).
 *
 * <p><b>Canonical identity.</b> Every template normalizes its slot names to positional
 * {@code {0}}, {@code {1}}, ... so {@code "catalog:{categoryId}:{page}"},
 * {@code "catalog:{0}:{1}"}, and {@code "catalog:{}:{}"} share one canonical spelling
 * ({@code "catalog:{0}:{1}"}), one {@link #equals}/{@link #hashCode} identity, and one breaker
 * shard. A single-slot template with an empty trailing literal ({@code "users:{id}"}) collapses to
 * {@link Kind#PREFIX} ({@code "users:*"}), so YAML overrides, programmatic prefixes, and templates
 * share one rule.
 *
 * <p><b>Validation.</b> Blank patterns, bare {@code "*"}, wildcards outside the final character,
 * mixing {@code '*'} with {@code '{'}/{@code '}'}, blank leading literals, empty internal
 * separators, unbalanced braces, and invalid slot tokens fail with
 * {@link IllegalArgumentException}.
 *
 * <p><b>Deterministic precedence.</b> {@link #PRECEDENCE} orders non-exact rules by longest
 * leading literal, then {@link Kind#TEMPLATE} before {@link Kind#PREFIX}, then total literal
 * length descending, then slot count descending, then canonical spelling ascending.
 */
@Internal
public final class KeyPattern {

  /** Shape of a parsed key pattern. */
  public enum Kind {
    /** Trailing-{@code '*'} prefix family ({@code "users:*"}). */
    PREFIX,
    /** Multi-slot or bounded flat-key template ({@code "catalog:{0}:{1}"}). */
    TEMPLATE,
    /** One exact business key ({@code "home_banner"}). */
    EXACT,
  }

  /** Matching precedence order across non-exact rules (highest precedence first). */
  public static final Comparator<KeyPattern> PRECEDENCE = (a, b) -> {
    int cmp = Integer.compare(b.literal.length(), a.literal.length());
    if (cmp != 0) {
      return cmp;
    }
    cmp = Boolean.compare(b.isTemplate(), a.isTemplate());
    if (cmp != 0) {
      return cmp;
    }
    cmp = Integer.compare(b.totalLiteralLength, a.totalLiteralLength);
    if (cmp != 0) {
      return cmp;
    }
    cmp = Integer.compare(b.slotCount, a.slotCount);
    if (cmp != 0) {
      return cmp;
    }
    return a.raw.compareTo(b.raw);
  };

  /** Inheritance freeze order: parents before children ({@code PREFIX}, then {@code TEMPLATE}, then {@code EXACT}). */
  public static final Comparator<KeyPattern> PARENTS_FIRST = Comparator.comparingInt((KeyPattern p) -> p.kind.ordinal())
    .thenComparingInt(p -> p.literal.length())
    .thenComparingInt(p -> p.totalLiteralLength)
    .thenComparingInt(p -> p.slotCount)
    .thenComparing(KeyPattern::raw);

  private static final String[] EMPTY_STRINGS = new String[0];

  private final Kind kind;
  private final String raw;
  private final int slotCount;
  private final int minLength;
  private final String literal;
  private final String[] literals;
  private final int totalLiteralLength;

  private KeyPattern(
    Kind kind,
    String raw,
    String literal,
    String[] literals,
    int slotCount,
    int totalLiteralLength,
    int minLength
  ) {
    this.kind = kind;
    this.raw = raw;
    this.literal = literal;
    this.literals = literals;
    this.slotCount = slotCount;
    this.totalLiteralLength = totalLiteralLength;
    this.minLength = minLength;
  }

  /**
   * Parsed pattern preserving the author's slot tokens and whether a prefix used explicit {@code '*'}.
   *
   * @param pattern          the canonical pattern identity
   * @param literals         template literals ({@code k + 1} entries for templates and collapsed
   *                         prefixes; empty for exact keys and explicit wildcards)
   * @param slotTokens       raw slot names ({@code ""}, canonical index, or Java identifier)
   * @param explicitWildcard {@code true} when written with a trailing {@code '*'}
   */
  public record ParsedTemplate(KeyPattern pattern, String[] literals, String[] slotTokens, boolean explicitWildcard) {}

  /**
   * Parses one exact, prefix, or template pattern into its canonical {@link KeyPattern}.
   *
   * @param pattern the configured pattern text
   * @return the canonical parsed pattern
   * @throws IllegalArgumentException when {@code pattern} is null, blank, or syntactically invalid
   */
  public static KeyPattern parse(String pattern) {
    return parseTemplate(pattern).pattern();
  }

  /**
   * Parses one pattern while retaining its original slot tokens for parameter binding.
   *
   * @param pattern the configured pattern text
   * @return the canonical pattern alongside raw literals, slot tokens, and wildcard flag
   * @throws IllegalArgumentException when {@code pattern} is null, blank, or syntactically invalid
   */
  public static ParsedTemplate parseTemplate(String pattern) {
    if (CacheKeysPolicy.invalidCacheKey(pattern)) {
      throw new IllegalArgumentException("key pattern must not be null or blank");
    }
    int star = pattern.indexOf('*');
    int open = pattern.indexOf('{');
    int close = pattern.indexOf('}');
    if (star >= 0) {
      if (open >= 0 || close >= 0) {
        throw new IllegalArgumentException(
          "wildcard '*' cannot be combined with template braces '{...}', got: " + CacheKeysPolicy.formatForLog(pattern)
        );
      }
      return parsePrefix(pattern, star);
    }
    if (open < 0 && close < 0) {
      KeyPattern exact = new KeyPattern(
        Kind.EXACT,
        pattern,
        pattern,
        EMPTY_STRINGS,
        0,
        pattern.length(),
        pattern.length()
      );
      return new ParsedTemplate(exact, EMPTY_STRINGS, EMPTY_STRINGS, false);
    }
    return parseBraces(pattern);
  }

  private static ParsedTemplate parsePrefix(String pattern, int star) {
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
    KeyPattern prefix = new KeyPattern(
      Kind.PREFIX,
      pattern,
      literal,
      EMPTY_STRINGS,
      0,
      literal.length(),
      literal.length()
    );
    return new ParsedTemplate(prefix, EMPTY_STRINGS, EMPTY_STRINGS, true);
  }

  private static ParsedTemplate parseBraces(String pattern) {
    List<String> literals = new ArrayList<>(4);
    List<String> tokens = new ArrayList<>(3);
    int length = pattern.length();
    int cursor = 0;

    while (cursor < length) {
      int open = pattern.indexOf('{', cursor);
      int close = pattern.indexOf('}', cursor);
      if (close >= 0 && (open < 0 || close < open)) {
        throw new IllegalArgumentException("unmatched '}' in key pattern: " + CacheKeysPolicy.formatForLog(pattern));
      }
      if (open < 0) {
        literals.add(pattern.substring(cursor));
        break;
      }
      literals.add(pattern.substring(cursor, open));
      int tokenEnd = pattern.indexOf('}', open + 1);
      if (tokenEnd < 0) {
        throw new IllegalArgumentException("unmatched '{' in key pattern: " + CacheKeysPolicy.formatForLog(pattern));
      }
      String token = pattern.substring(open + 1, tokenEnd);
      if (token.indexOf('{') >= 0) {
        throw new IllegalArgumentException("nested '{' in key pattern: " + CacheKeysPolicy.formatForLog(pattern));
      }
      validateSlotToken(pattern, token);
      tokens.add(token);
      cursor = tokenEnd + 1;
      if (cursor == length) {
        literals.add("");
      }
    }

    int slotCount = tokens.size();
    String leading = literals.get(0);
    if (leading.isBlank()) {
      throw new IllegalArgumentException(
        "key pattern template must begin with a non-blank literal prefix, got: " + CacheKeysPolicy.formatForLog(pattern)
      );
    }

    int totalLiteralLength = 0;
    for (int i = 0; i < literals.size(); i++) {
      String part = literals.get(i);
      if (i > 0 && i < slotCount && part.isEmpty()) {
        throw new IllegalArgumentException(
          "adjacent template slots require a non-empty literal separator, got: " + CacheKeysPolicy.formatForLog(pattern)
        );
      }
      totalLiteralLength += part.length();
    }

    String[] literalArray = literals.toArray(String[]::new);
    String[] tokenArray = tokens.toArray(String[]::new);
    if (slotCount == 1 && literalArray[1].isEmpty()) {
      KeyPattern collapsed = new KeyPattern(
        Kind.PREFIX,
        leading + "*",
        leading,
        EMPTY_STRINGS,
        0,
        leading.length(),
        leading.length()
      );
      return new ParsedTemplate(collapsed, literalArray, tokenArray, false);
    }

    StringBuilder canonical = new StringBuilder(totalLiteralLength + slotCount * 4);
    for (int i = 0; i < slotCount; i++) {
      canonical.append(literalArray[i]).append('{').append(i).append('}');
    }
    canonical.append(literalArray[slotCount]);
    KeyPattern template = new KeyPattern(
      Kind.TEMPLATE,
      canonical.toString(),
      leading,
      literalArray,
      slotCount,
      totalLiteralLength,
      totalLiteralLength + slotCount
    );
    return new ParsedTemplate(template, literalArray, tokenArray, false);
  }

  private static void validateSlotToken(String pattern, String token) {
    if (token.isEmpty() || parseSlotIndex(token) >= 0) {
      return;
    }
    if (!isJavaIdentifier(token)) {
      throw new IllegalArgumentException(
        "invalid template slot '{" +
          CacheKeysPolicy.formatForLog(token) +
          "}' in key pattern: " +
          CacheKeysPolicy.formatForLog(pattern)
      );
    }
  }

  /**
   * Parses a canonical non-negative positional slot index ({@code "0"}, {@code "1"}, ...) without
   * leading zeros or signs.
   *
   * @param token the raw slot token inside braces
   * @return the non-negative index, or {@code -1} when {@code token} is not a positional index
   */
  public static int parseSlotIndex(String token) {
    return parseSlotIndex(token, 0);
  }

  /**
   * Parses a canonical non-negative integer index starting at {@code start} without leading zeros,
   * signs, or substring allocation.
   *
   * @param text  the source text
   * @param start inclusive start index within {@code text}
   * @return the non-negative index, or {@code -1} when invalid or out of {@code int} range
   */
  public static int parseSlotIndex(String text, int start) {
    int length = text.length();
    int digits = length - start;
    if (digits <= 0 || digits > 10 || (digits > 1 && text.charAt(start) == '0')) {
      return -1;
    }
    long value = 0L;
    for (int i = start; i < length; i++) {
      int digit = text.charAt(i) - '0';
      if (digit < 0 || digit > 9) {
        return -1;
      }
      value = value * 10L + digit;
    }
    return value <= Integer.MAX_VALUE ? (int) value : -1;
  }

  private static boolean isJavaIdentifier(String token) {
    if (!Character.isJavaIdentifierStart(token.charAt(0))) {
      return false;
    }
    for (int i = 1; i < token.length(); i++) {
      if (!Character.isJavaIdentifierPart(token.charAt(i))) {
        return false;
      }
    }
    return true;
  }

  /** Returns this pattern's shape. */
  public Kind kind() {
    return kind;
  }

  /** Returns whether this pattern is a trailing-{@code '*'} prefix family. */
  public boolean isPrefix() {
    return kind == Kind.PREFIX;
  }

  /** Returns whether this pattern is a template pattern. */
  public boolean isTemplate() {
    return kind == Kind.TEMPLATE;
  }

  /** Returns whether this pattern is an exact business key. */
  public boolean isExact() {
    return kind == Kind.EXACT;
  }

  /**
   * Returns the canonical pattern spelling ({@code "users:*"}, {@code "catalog:{0}:{1}"}, or the
   * exact key).
   */
  public String raw() {
    return raw;
  }

  /** Returns the leading literal for prefix/template patterns, or the full key for exact patterns. */
  public String literal() {
    return literal;
  }

  /** Returns the slot count for templates, or {@code 0} for prefix and exact patterns. */
  public int slotCount() {
    return slotCount;
  }

  /** Returns the circuit-breaker shard identifier ({@link #raw()} for templates, {@link #literal()} otherwise). */
  public String shardKey() {
    return kind == Kind.TEMPLATE ? raw : literal;
  }

  /**
   * Whether this pattern is {@code child}'s strict parent for inheritance.
   *
   * <p>A {@link Kind#PREFIX} is parent of strictly longer prefixes, any template whose leading
   * literal starts with the prefix (including equal leading literals), and any matching exact key.
   * A {@link Kind#TEMPLATE} is parent of any exact key it matches.
   *
   * @param child the candidate child pattern
   * @return whether {@code child} inherits from this pattern
   */
  public boolean isParentOf(KeyPattern child) {
    Objects.requireNonNull(child, "child");
    return switch (kind) {
      case PREFIX -> (child.kind != Kind.PREFIX || literal.length() < child.literal.length()) &&
        child.literal.startsWith(literal);
      case TEMPLATE -> child.kind == Kind.EXACT && matches(child.literal);
      case EXACT -> false;
    };
  }

  /**
   * Tests one business key against this pattern without allocating.
   *
   * <p>For templates, each internal separator {@code L_j} is located from {@code cursor + 1} so
   * every slot spans at least one character, and {@code cursor < end} guarantees no internal
   * separator overlaps the trailing literal {@code L_k}.
   *
   * @param key the business key
   * @return whether this pattern matches {@code key}
   */
  public boolean matches(String key) {
    Objects.requireNonNull(key, "key");
    return switch (kind) {
      case EXACT -> key.equals(literal);
      case PREFIX -> key.startsWith(literal);
      case TEMPLATE -> matchesTemplate(key);
    };
  }

  private boolean matchesTemplate(String key) {
    if (key.length() < minLength || !key.startsWith(literal)) {
      return false;
    }
    String tail = literals[slotCount];
    if (!tail.isEmpty() && !key.endsWith(tail)) {
      return false;
    }
    int end = key.length() - tail.length();
    int cursor = literal.length();
    for (int j = 1; j < slotCount; j++) {
      String sep = literals[j];
      int pos = key.indexOf(sep, cursor + 1);
      if (pos < 0 || (cursor = pos + sep.length()) >= end) {
        return false;
      }
    }
    return true;
  }

  @Override
  public boolean equals(@Nullable Object other) {
    return other instanceof KeyPattern pattern && kind == pattern.kind && raw.equals(pattern.raw);
  }

  @Override
  public int hashCode() {
    return 31 * raw.hashCode() + kind.hashCode();
  }

  @Override
  public String toString() {
    return raw;
  }
}
