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
package io.github.hyshmily.zeta.annotation.support;

import org.jspecify.annotations.Nullable;

/**
 * The canonical decimal integers a physical key carries: a SpEL argument reference ({@code p0},
 * {@code a12}), a key's length field, and a signed scalar part. One parser family keeps them from
 * drifting on the rules that matter — no empty field, no leading zero, digits only, no {@code -0},
 * no explicit {@code +}, and a value that fits the target type.
 *
 * <p>Every parser accepts exactly the text the encoder can write. A decoder that also accepted
 * {@code +5}, {@code 05} or {@code 1e3} would mint a physical key no invalidation can reproduce,
 * so the entry would outlive every {@code @ZetaInvalidate} aimed at it.
 */
final class CanonicalInt {

  private CanonicalInt() {}

  /**
   * Parses {@code text[start, end)} as a canonical non-negative decimal integer.
   *
   * @param text  the containing text
   * @param start the first digit
   * @param end   the exclusive end
   * @return the value, or {@code -1} when the field is empty, has a leading zero, is non-numeric,
   *         or overflows an {@code int}
   */
  static int parse(String text, int start, int end) {
    int length = end - start;
    if (length <= 0 || length > 10 || (length > 1 && text.charAt(start) == '0')) {
      return -1;
    }
    long value = 0L;
    for (int i = start; i < end; i++) {
      int digit = text.charAt(i) - '0';
      if (digit < 0 || digit > 9) {
        return -1;
      }
      value = value * 10L + digit;
    }
    return value <= Integer.MAX_VALUE ? (int) value : -1;
  }

  /**
   * Returns whether {@code text[start, end)} is the exact decimal form {@link
   * java.math.BigInteger#toString()} produces: an optional {@code -}, at least one digit, no
   * leading zero unless the value is {@code 0}, and never {@code -0}.
   *
   * @param text  the containing text
   * @param start the first character of the token
   * @param end   the exclusive end
   * @return {@code true} when the token is canonical
   */
  static boolean isCanonicalSignedDecimal(String text, int start, int end) {
    if (start >= end) {
      return false;
    }
    boolean negative = text.charAt(start) == '-';
    int i = negative ? start + 1 : start;
    if (i >= end || (text.charAt(i) == '0' && (negative || end - i > 1))) {
      return false;
    }
    for (; i < end; i++) {
      char ch = text.charAt(i);
      if (ch < '0' || ch > '9') {
        return false;
      }
    }
    return true;
  }

  /**
   * Parses the canonical signed decimal {@link java.lang.Long#toString()} produces, including
   * {@link Long#MIN_VALUE} whose magnitude exceeds {@link Long#MAX_VALUE}.
   *
   * @param text  the containing text
   * @param start the first character of the token
   * @param end   the exclusive end
   * @return the value, or {@code null} when the token is empty, has a leading zero or an explicit
   *         {@code +}, is non-numeric, or overflows a {@code long}
   */
  static @Nullable Long parseSignedLong(String text, int start, int end) {
    if (start >= end) {
      return null;
    }
    boolean negative = text.charAt(start) == '-';
    int i = negative ? start + 1 : start;
    int digits = end - i;
    if (digits <= 0 || digits > 19 || (text.charAt(i) == '0' && (negative || digits > 1))) {
      return null;
    }
    // Accumulate negatively so Long.MIN_VALUE, whose magnitude does not fit a positive long,
    // still round-trips.
    long limit = negative ? Long.MIN_VALUE : -Long.MAX_VALUE;
    long multmin = limit / 10L;
    long result = 0L;
    for (; i < end; i++) {
      int digit = text.charAt(i) - '0';
      if (digit < 0 || digit > 9 || result < multmin) {
        return null;
      }
      result *= 10L;
      if (result < limit + digit) {
        return null;
      }
      result -= digit;
    }
    return negative ? result : -result;
  }
}
