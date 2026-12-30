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

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Immutable, canonical set of key prefixes an App session subscribes to on its Worker downlink.
 *
 * <p>Non-wildcard subscriptions store a lexicographically sorted, prefix-free array (no entry
 * starts with another entry), enabling exact {@code O(log K)} key matching and two-way prefix
 * overlap tests with zero allocations.
 */
@Internal
public final class PrefixSubscription {

  /** Empty subscription receiving heartbeats, {@code INVALIDATE_ALL}, and an empty snapshot. */
  public static final PrefixSubscription NONE = new PrefixSubscription(false, new String[0]);

  /** Wildcard subscription matching every key and prefix. */
  public static final PrefixSubscription WILDCARD = new PrefixSubscription(true, new String[0]);

  private final int hash;
  private final boolean wildcard;
  private final String[] prefixes;

  private PrefixSubscription(boolean wildcard, String[] prefixes) {
    this.wildcard = wildcard;
    this.prefixes = prefixes;
    this.hash = wildcard ? 1 : 31 * Arrays.hashCode(prefixes);
  }

  /**
   * Builds a canonical subscription from literal prefixes or bare {@code "*"}.
   *
   * @param prefixes literal prefixes or bare {@code "*"}; {@code null} or empty yields {@link #NONE}
   * @return the canonical subscription
   * @throws IllegalArgumentException when any entry is {@code null} or blank
   */
  public static PrefixSubscription of(String... prefixes) {
    return prefixes == null || prefixes.length == 0 ? NONE : of(Arrays.asList(prefixes));
  }

  /**
   * Builds a canonical subscription from literal prefixes or bare {@code "*"}.
   *
   * @param prefixes literal prefixes or bare {@code "*"}; {@code null} or empty yields {@link #NONE}
   * @return the canonical subscription
   * @throws IllegalArgumentException when any entry is {@code null} or blank
   */
  public static PrefixSubscription of(@Nullable Collection<String> prefixes) {
    if (prefixes == null || prefixes.isEmpty()) {
      return NONE;
    }
    String[] raw = new String[prefixes.size()];
    boolean wildcard = false;
    int i = 0;
    for (String prefix : prefixes) {
      if (CacheKeysPolicy.invalidCacheKey(prefix)) {
        throw new IllegalArgumentException("subscription prefix must not be null or blank");
      }
      if ("*".equals(prefix)) {
        wildcard = true;
      } else if (!wildcard) {
        raw[i++] = prefix;
      }
    }
    if (wildcard) {
      return WILDCARD;
    }
    return canonicalize(i == raw.length ? raw : Arrays.copyOf(raw, i));
  }

  /** Builds a canonical non-wildcard subscription from already-validated wire prefixes. */
  static PrefixSubscription ofLiterals(String[] raw) {
    return raw.length == 0 ? NONE : canonicalize(raw);
  }

  /**
   * Returns whether {@code entry} is a valid explicit subscription entry: bare {@code "*"} or a
   * non-blank literal prefix containing no {@code '*'}.
   */
  public static boolean isValidEntry(@Nullable String entry) {
    return entry != null && !CacheKeysPolicy.invalidCacheKey(entry) && ("*".equals(entry) || entry.indexOf('*') < 0);
  }

  /**
   * Validates one explicit subscription entry from configuration or {@code KeyPolicyRegistry}.
   *
   * @param entry candidate subscription entry
   * @throws IllegalArgumentException when {@code entry} is {@code null}, blank, or contains
   *                                  {@code '*'} other than bare {@code "*"}
   */
  public static void requireValidEntry(@Nullable String entry) {
    if (entry == null || CacheKeysPolicy.invalidCacheKey(entry)) {
      throw new IllegalArgumentException("subscription entry must not be null or blank");
    }
    if (!"*".equals(entry) && entry.indexOf('*') >= 0) {
      String display = CacheKeysPolicy.formatForLog(entry);
      String suggested = CacheKeysPolicy.formatForLog(entry.replace("*", ""));
      throw new IllegalArgumentException(
        "subscription prefix '" +
          display +
          "' must not contain '*'; use literal prefix '" +
          suggested +
          "' instead of '" +
          display +
          "', or bare '*' for wildcard"
      );
    }
  }

  private static PrefixSubscription canonicalize(String[] raw) {
    Arrays.sort(raw);
    int kept = 0;
    for (String candidate : raw) {
      if (kept > 0 && candidate.startsWith(raw[kept - 1])) {
        continue;
      }
      raw[kept++] = candidate;
    }
    return new PrefixSubscription(false, kept == raw.length ? raw : Arrays.copyOf(raw, kept));
  }

  /** Returns whether this subscription matches every key. */
  public boolean isWildcard() {
    return wildcard;
  }

  /** Returns whether this subscription matches no key-scoped frames. */
  public boolean isEmpty() {
    return !wildcard && prefixes.length == 0;
  }

  /** Returns an immutable snapshot of the canonical sorted prefix-free prefixes. */
  public List<String> prefixes() {
    return List.of(prefixes);
  }

  /** Returns the number of canonical literal prefixes ({@code 0} for wildcard or empty). */
  public int prefixCount() {
    return prefixes.length;
  }

  /** Package-private zero-copy access to the immutable backing array for wire encoding. */
  String[] rawPrefixes() {
    return prefixes;
  }

  /**
   * Returns whether {@code key} is covered by this subscription.
   *
   * @param key non-null business key
   * @return {@code true} for wildcard or when some subscribed prefix is a prefix of {@code key}
   */
  public boolean matchesKey(String key) {
    return wildcard || matchedPrefix(key) != null;
  }

  /**
   * Returns the unique subscribed prefix matching {@code key}, or {@code null} when wildcard,
   * empty, or unmatched.
   *
   * @param key non-null business key
   * @return the matching prefix, or {@code null}
   */
  public @Nullable String matchedPrefix(String key) {
    if (wildcard || prefixes.length == 0) {
      return null;
    }
    int idx = Arrays.binarySearch(prefixes, key);
    if (idx >= 0) {
      return prefixes[idx];
    }
    int insertion = ~idx;
    return insertion > 0 && key.startsWith(prefixes[insertion - 1]) ? prefixes[insertion - 1] : null;
  }

  /**
   * Returns whether any key under {@code prefix} can match this subscription (two-way overlap:
   * some subscribed prefix is an ancestor or descendant of {@code prefix}).
   *
   * @param prefix non-null key prefix
   * @return {@code true} when the two prefix spaces overlap
   */
  public boolean matchesPrefix(String prefix) {
    if (wildcard) {
      return true;
    }
    if (prefixes.length == 0) {
      return false;
    }
    int idx = Arrays.binarySearch(prefixes, prefix);
    if (idx >= 0) {
      return true;
    }
    int insertion = ~idx;
    return (
      (insertion > 0 && prefix.startsWith(prefixes[insertion - 1])) ||
      (insertion < prefixes.length && prefixes[insertion].startsWith(prefix))
    );
  }

  /**
   * Returns the canonical union of this subscription and {@code other}, minimizing away redundant
   * descendant prefixes.
   *
   * @param other the subscription to merge with
   * @return the canonical union
   */
  public PrefixSubscription union(PrefixSubscription other) {
    Objects.requireNonNull(other, "other must not be null");
    if (this.wildcard || other.wildcard) {
      return WILDCARD;
    }
    if (this.prefixes.length == 0) {
      return other;
    }
    if (other.prefixes.length == 0 || this.equals(other)) {
      return this;
    }
    String[] left = this.prefixes;
    String[] right = other.prefixes;
    String[] merged = new String[left.length + right.length];
    int i = 0;
    int j = 0;
    int kept = 0;
    while (i < left.length || j < right.length) {
      String next;
      if (j >= right.length || (i < left.length && left[i].compareTo(right[j]) <= 0)) {
        next = left[i++];
      } else {
        next = right[j++];
      }
      if (kept > 0 && next.startsWith(merged[kept - 1])) {
        continue;
      }
      merged[kept++] = next;
    }
    if (kept > WireCodec.MAX_SUBSCRIBE_PREFIXES) {
      throw new IllegalArgumentException(
        "Merged subscription exceeds " + WireCodec.MAX_SUBSCRIBE_PREFIXES + " prefixes: " + kept
      );
    }
    if (kept == left.length && Arrays.equals(merged, 0, kept, left, 0, kept)) {
      return this;
    }
    if (kept == right.length && Arrays.equals(merged, 0, kept, right, 0, kept)) {
      return other;
    }
    return new PrefixSubscription(false, kept == merged.length ? merged : Arrays.copyOf(merged, kept));
  }

  @Override
  public boolean equals(@Nullable Object other) {
    return (
      this == other ||
      (other instanceof PrefixSubscription sub &&
        hash == sub.hash &&
        wildcard == sub.wildcard &&
        Arrays.equals(prefixes, sub.prefixes))
    );
  }

  @Override
  public int hashCode() {
    return hash;
  }

  @Override
  public String toString() {
    return wildcard ? "PrefixSubscription[*]" : "PrefixSubscription" + Arrays.toString(prefixes);
  }
}
