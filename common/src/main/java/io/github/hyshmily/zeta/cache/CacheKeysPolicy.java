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
package io.github.hyshmily.zeta.cache;

import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/**
 * The key rules every layer shares: what a valid key or prefix is, how a collection of keys is
 * filtered and deduplicated, and how a key is rendered for a log line.
 *
 * <p><b>No envelope.</b> A cache key is exactly the string the caller wrote — {@code users:42},
 * {@code app:v1:orders:9}, {@code home_banner}. Nothing is prefixed, suffixed or encoded, so the
 * facade, an annotation expression, a {@code CacheLoader}, a {@code SyncEvent}, a heat lease and a
 * Worker rule all see the same text. The price of that identity is that a prefix is only a prefix:
 * {@code clearPrefix("user")} collects {@code users:1} as well, so a key scheme that sweeps by
 * prefix must end its segments with a separator ({@code "users:"}).
 *
 * <p><b>Prefixes nest.</b> {@code users:} and {@code users:vip:} are both legal prefixes of
 * {@code users:vip:1}, so every prefix consumer — the policy registry's longest-prefix match, the
 * keep-warm probe, the wire's prefix-overlap test — orders its candidates longest-first.
 *
 * <p><b>Validation.</b> Keys and prefixes are validated once at each entry boundary: the facade
 * asserts its single-key and prefix arguments ({@link #requireValidKey},
 * {@link #requireValidPrefix}) and filters/deduplicates its collection arguments through
 * {@link #distinctValidKeys}; the annotation integration rejects a blank or absent key expression;
 * and the sync layer guards the wire. Engine methods ({@link HotKeyCache}, {@link AccessCounter})
 * therefore assume valid, distinct keys on every path — single-key and collection alike.
 */
@Internal
public final class CacheKeysPolicy {

  /**
   * Renders a key, a prefix or an expression result for a log line or an exception message,
   * escaping ASCII control characters as {@code \}{@code uXXXX}.
   *
   * <p>A key may hold any character — it is the caller's own string — and U+0000, CR and LF are
   * invisible or destructive in a terminal: two different keys would print identically, or forge a
   * second line. Every diagnostic path renders through here.
   *
   * @param text the text to render
   * @return {@code text} itself when it holds no control character
   */
  public static String formatForLog(String text) {
    StringBuilder escaped = null;
    for (int i = 0, length = text.length(); i < length; i++) {
      char ch = text.charAt(i);
      if (ch < 0x20 || ch == 0x7F) {
        if (escaped == null) {
          escaped = new StringBuilder(length + 8).append(text, 0, i);
        }
        escaped
          .append("\\u")
          .append(Character.forDigit((ch >>> 12) & 0xF, 16))
          .append(Character.forDigit((ch >>> 8) & 0xF, 16))
          .append(Character.forDigit((ch >>> 4) & 0xF, 16))
          .append(Character.forDigit(ch & 0xF, 16));
      } else if (escaped != null) {
        escaped.append(ch);
      }
    }
    return escaped == null ? text : escaped.toString();
  }

  /**
   * Checks whether the given cache key is invalid (null or blank).
   *
   * @param cacheKey the key to validate (may be {@code null})
   * @return {@code true} if the key is {@code null} or blank
   */
  public static boolean invalidCacheKey(@Nullable String cacheKey) {
    return cacheKey == null || cacheKey.isBlank();
  }

  /**
   * Asserts that a single business key is neither {@code null} nor blank.
   *
   * @param cacheKey the key to validate
   * @throws IllegalArgumentException when {@code cacheKey} is {@code null} or blank
   */
  public static void requireValidKey(@Nullable String cacheKey) {
    if (invalidCacheKey(cacheKey)) {
      throw new IllegalArgumentException("cacheKey must not be null or blank");
    }
  }

  /**
   * Asserts that a business key prefix is neither {@code null} nor blank.
   *
   * @param prefix the prefix to validate
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  public static void requireValidPrefix(@Nullable String prefix) {
    if (invalidCacheKey(prefix)) {
      throw new IllegalArgumentException("prefix must not be null or blank");
    }
  }

  /**
   * Whether {@code key} lies under {@code prefix} — the one prefix test every extension point
   * ({@code HotKeyContext.inPrefix}, {@code HeatLease.inPrefix}, {@code WorkerDecision.inPrefix},
   * {@code SyncEvent.affectsPrefix}) answers with.
   *
   * <p><b>A blank prefix is an error, not a wildcard.</b> {@code startsWith("")} is true for every
   * key, so a handler fed a missing configuration value would treat the whole table as one family.
   * The prefix is validated with the same rule and the same exception as {@code Zeta.clearPrefix}.
   *
   * @param prefix the family prefix
   * @param key    the business key (non-null by the caller's own invariant)
   * @return whether {@code key} starts with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  public static boolean startsWith(@Nullable String prefix, String key) {
    requireValidPrefix(prefix);
    return key.startsWith(prefix);
  }

  /**
   * Strips {@code prefix} from {@code key} if {@code key} starts with it.
   *
   * @param prefix the family prefix (must not be {@code null} or blank)
   * @param key    the business key
   * @return the remaining suffix after {@code prefix}, or {@code null} when {@code key} does not
   *         start with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  public static @Nullable String stripPrefix(String prefix, String key) {
    requireValidPrefix(prefix);
    return key.startsWith(prefix) ? key.substring(prefix.length()) : null;
  }

  /**
   * Filters a caller-supplied key collection down to its distinct valid elements, keeping the first
   * occurrence of each key in input order.
   *
   * <p>The facade's collection verbs call this once at the boundary so the engine below neither
   * re-validates keys nor allocates duplicate stamps, flights or wire entries for repeated keys.
   * The returned list is an immutable snapshot, so a concurrent mutation of the caller's collection
   * cannot inject an unchecked element into deferred transactional work.
   *
   * @param cacheKeys the keys to filter (never {@code null}; {@code null} elements are allowed and
   *                  dropped)
   * @return an immutable list of distinct non-null, non-blank keys in first-seen order
   */
  public static List<String> distinctValidKeys(Collection<String> cacheKeys) {
    Iterator<String> it = cacheKeys.iterator();
    if (!it.hasNext()) {
      return List.of();
    }
    String first = it.next();
    if (!it.hasNext()) {
      return invalidCacheKey(first) ? List.of() : List.of(first);
    }
    Set<String> distinct = new LinkedHashSet<>(CollectionSizing.capacity(cacheKeys.size()));
    if (!invalidCacheKey(first)) {
      distinct.add(first);
    }
    while (it.hasNext()) {
      String key = it.next();
      if (!invalidCacheKey(key)) {
        distinct.add(key);
      }
    }
    return distinct.isEmpty() ? List.of() : List.copyOf(distinct);
  }

  /**
   * Utility class — no instantiation.
   */
  private CacheKeysPolicy() {}
}
