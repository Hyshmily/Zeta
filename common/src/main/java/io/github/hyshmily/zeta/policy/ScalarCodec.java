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

import io.github.hyshmily.zeta.util.Internal;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * Reversible scalar codec pairing a canonical parser with the exact output character alphabet of
 * {@link String#valueOf(Object)}.
 *
 * <p>Covers the 17 supported JDK scalar types (primitives and wrappers included) and canonical
 * enums whose every constant satisfies {@code name().equals(toString())}. Non-canonical spellings
 * such as {@code "01"}, {@code "+1"}, {@code "-0"}, Arabic-Indic digits, uppercase or short UUIDs,
 * padded numbers, {@code "1.0d"}, {@code "PT60S"}, and {@code "12:00:00"} are rejected by the
 * round-trip equality check.
 */
@Internal
public final class ScalarCodec {

  private static final char[] EMPTY_CHARS = new char[0];

  private static final CharAlphabet ALL_CHARS = CharAlphabet.all();
  private static final CharAlphabet BOOL_CHARS = CharAlphabet.of("aeflrstu");
  private static final CharAlphabet INT_CHARS = CharAlphabet.of("0123456789-");
  private static final CharAlphabet DATE_CHARS = CharAlphabet.of("0123456789-+");
  private static final CharAlphabet TIME_CHARS = CharAlphabet.of("0123456789:.");
  private static final CharAlphabet DECIMAL_CHARS = CharAlphabet.of("0123456789.E+-");
  private static final CharAlphabet UUID_CHARS = CharAlphabet.of("0123456789abcdef-");
  private static final CharAlphabet INSTANT_CHARS = CharAlphabet.of("0123456789-+:T.Z");
  private static final CharAlphabet DATE_TIME_CHARS = CharAlphabet.of("0123456789-+:T.");
  private static final CharAlphabet DURATION_CHARS = CharAlphabet.of("0123456789PTHMS.-");
  private static final CharAlphabet FLOAT_CHARS = CharAlphabet.of("0123456789.E-NaInftyi");

  private static final Map<Class<?>, ScalarCodec> BUILT_IN = Map.ofEntries(
    entry(String.class, 0, ALL_CHARS, null),
    entry(Character.class, 1, ALL_CHARS, null),
    entry(Boolean.class, 0, BOOL_CHARS, ScalarCodec::parseBoolean),
    entry(Byte.class, 0, INT_CHARS, Byte::valueOf),
    entry(Short.class, 0, INT_CHARS, Short::valueOf),
    entry(Integer.class, 0, INT_CHARS, Integer::valueOf),
    entry(Long.class, 0, INT_CHARS, Long::valueOf),
    entry(Float.class, 0, FLOAT_CHARS, Float::valueOf),
    entry(Double.class, 0, FLOAT_CHARS, Double::valueOf),
    entry(BigInteger.class, 0, INT_CHARS, BigInteger::new),
    entry(BigDecimal.class, 0, DECIMAL_CHARS, BigDecimal::new),
    entry(UUID.class, 36, UUID_CHARS, UUID::fromString),
    entry(LocalDate.class, 0, DATE_CHARS, LocalDate::parse),
    entry(LocalTime.class, 0, TIME_CHARS, LocalTime::parse),
    entry(LocalDateTime.class, 0, DATE_TIME_CHARS, LocalDateTime::parse),
    entry(Instant.class, 0, INSTANT_CHARS, Instant::parse),
    entry(Duration.class, 0, DURATION_CHARS, Duration::parse)
  );

  private final int fixedLength;
  private final boolean charType;
  private final boolean stringType;
  private final Class<?> boxedType;
  private final CharAlphabet alphabet;
  private final @Nullable Map<String, Enum<?>> enumConstants;
  private final @Nullable Function<String, @Nullable Object> parser;

  private ScalarCodec(
    Class<?> boxedType,
    int fixedLength,
    CharAlphabet alphabet,
    @Nullable Function<String, @Nullable Object> parser,
    @Nullable Map<String, Enum<?>> enumConstants
  ) {
    this.boxedType = boxedType;
    this.fixedLength = fixedLength;
    this.alphabet = alphabet;
    this.parser = parser;
    this.enumConstants = enumConstants;
    this.stringType = boxedType == String.class;
    this.charType = boxedType == Character.class;
  }

  /**
   * Resolves the reversible codec for {@code type}, or returns {@code null} when {@code type} is
   * not reversible.
   *
   * @param type the declared or {@code ResolvableType}-resolved parameter type
   * @return the codec, or {@code null} when unsupported
   */
  public static @Nullable ScalarCodec of(Class<?> type) {
    Class<?> boxed = box(type);
    ScalarCodec builtIn = BUILT_IN.get(boxed);
    if (builtIn != null) {
      return builtIn;
    }
    return boxed.isEnum() ? forEnum(boxed) : null;
  }

  /**
   * Whether a value of {@code type} can be an array, {@link Collection}, or {@link Map} at
   * runtime. Final non-array, non-collection, non-map classes and primitives return {@code false}
   * so template formatters skip container checks statically.
   *
   * @param type the parameter type
   * @return {@code true} if a runtime container check is required
   */
  public static boolean canBeContainer(Class<?> type) {
    return (
      !type.isPrimitive() &&
      (type.isArray() ||
        Collection.class.isAssignableFrom(type) ||
        Map.class.isAssignableFrom(type) ||
        !Modifier.isFinal(type.getModifiers()))
    );
  }

  /** Whether {@code value} is an array, {@link Collection}, or {@link Map}. */
  public static boolean isContainer(Object value) {
    return value.getClass().isArray() || value instanceof Collection<?> || value instanceof Map<?, ?>;
  }

  /** Returns the boxed type accepted and produced by this codec. */
  public Class<?> type() {
    return boxedType;
  }

  /** Returns the exact encoded character width ({@code 36} for UUID, {@code 1} for char), or {@code 0}. */
  public int fixedLength() {
    return fixedLength;
  }

  /** Whether this codec handles {@link String}. */
  public boolean isString() {
    return stringType;
  }

  /** Whether this codec handles {@code char} or {@link Character}. */
  public boolean isChar() {
    return charType;
  }

  /** Whether {@code ch} can appear in the canonical {@link String#valueOf(Object)} output. */
  public boolean canContainChar(char ch) {
    return alphabet.contains(ch);
  }

  /**
   * Decodes one slice strictly under canonical round-trip equality.
   *
   * @param slice the raw key slice for this slot
   * @return the decoded scalar, or {@code null} when malformed or non-canonical
   */
  public @Nullable Object decode(String slice) {
    if (enumConstants != null) {
      return enumConstants.get(slice);
    }
    if (stringType) {
      return slice.isBlank() ? null : slice;
    }
    if (charType) {
      return slice.length() == 1 ? slice.charAt(0) : null;
    }
    if (fixedLength > 0 && slice.length() != fixedLength) {
      return null;
    }
    Function<String, @Nullable Object> fn = parser;
    if (fn == null) {
      return null;
    }
    try {
      Object decoded = fn.apply(slice);
      return decoded != null && String.valueOf(decoded).equals(slice) ? decoded : null;
    } catch (RuntimeException malformed) {
      return null;
    }
  }

  /** Returns the boxed wrapper class for a primitive type, or {@code type} unchanged otherwise. */
  public static Class<?> box(Class<?> type) {
    if (!type.isPrimitive()) {
      return type;
    }
    if (type == int.class) {
      return Integer.class;
    }
    if (type == long.class) {
      return Long.class;
    }
    if (type == boolean.class) {
      return Boolean.class;
    }
    if (type == double.class) {
      return Double.class;
    }
    if (type == float.class) {
      return Float.class;
    }
    if (type == short.class) {
      return Short.class;
    }
    if (type == byte.class) {
      return Byte.class;
    }
    return type == char.class ? Character.class : type;
  }

  private static @Nullable Object parseBoolean(String value) {
    if ("true".equals(value)) {
      return Boolean.TRUE;
    }
    if ("false".equals(value)) {
      return Boolean.FALSE;
    }
    return null;
  }

  private static Map.Entry<Class<?>, ScalarCodec> entry(
    Class<?> type,
    int fixedLength,
    CharAlphabet alphabet,
    @Nullable Function<String, @Nullable Object> parser
  ) {
    return Map.entry(type, new ScalarCodec(type, fixedLength, alphabet, parser, null));
  }

  private static @Nullable ScalarCodec forEnum(Class<?> enumType) {
    Object[] constants = enumType.getEnumConstants();
    if (constants == null || constants.length == 0) {
      return null;
    }
    Map<String, Enum<?>> lookup = new HashMap<>(constants.length * 2);
    CharAlphabet.Builder chars = new CharAlphabet.Builder();
    for (Object raw : constants) {
      Enum<?> constant = (Enum<?>) raw;
      String name = constant.name();
      if (!name.equals(constant.toString())) {
        return null;
      }
      lookup.put(name, constant);
      chars.addAll(name);
    }
    return new ScalarCodec(enumType, 0, chars.build(), null, Map.copyOf(lookup));
  }

  /** Compact character-set predicate backed by a 128-bit ASCII mask plus optional non-ASCII chars. */
  private static final class CharAlphabet {

    private static final CharAlphabet ALL = new CharAlphabet(true, 0L, 0L, EMPTY_CHARS);

    private final long asciiLow;
    private final long asciiHigh;
    private final char[] nonAscii;
    private final boolean allChars;

    private CharAlphabet(boolean allChars, long asciiLow, long asciiHigh, char[] nonAscii) {
      this.allChars = allChars;
      this.asciiLow = asciiLow;
      this.asciiHigh = asciiHigh;
      this.nonAscii = nonAscii;
    }

    static CharAlphabet all() {
      return ALL;
    }

    static CharAlphabet of(String chars) {
      Builder builder = new Builder();
      builder.addAll(chars);
      return builder.build();
    }

    boolean contains(char ch) {
      if (allChars) {
        return true;
      }
      if (ch < 64) {
        return (asciiLow & (1L << ch)) != 0L;
      }
      if (ch < 128) {
        return (asciiHigh & (1L << (ch - 64))) != 0L;
      }
      for (char candidate : nonAscii) {
        if (candidate == ch) {
          return true;
        }
      }
      return false;
    }

    private static final class Builder {

      private long asciiLow;
      private long asciiHigh;
      private @Nullable StringBuilder nonAscii;

      void addAll(String chars) {
        for (int i = 0; i < chars.length(); i++) {
          char ch = chars.charAt(i);
          if (ch < 64) {
            asciiLow |= 1L << ch;
          } else if (ch < 128) {
            asciiHigh |= 1L << (ch - 64);
          } else {
            if (nonAscii == null) {
              nonAscii = new StringBuilder();
            }
            if (!containsChar(nonAscii, ch)) {
              nonAscii.append(ch);
            }
          }
        }
      }

      private static boolean containsChar(StringBuilder chars, char target) {
        for (int i = 0; i < chars.length(); i++) {
          if (chars.charAt(i) == target) {
            return true;
          }
        }
        return false;
      }

      CharAlphabet build() {
        char[] extras = nonAscii == null ? EMPTY_CHARS : nonAscii.toString().toCharArray();
        return new CharAlphabet(false, asciiLow, asciiHigh, extras);
      }
    }
  }
}
