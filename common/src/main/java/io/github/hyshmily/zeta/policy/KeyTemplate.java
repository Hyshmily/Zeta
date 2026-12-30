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
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * Compiled flat-key template providing zero-SpEL forward formatting and, when reversible, an
 * {@code O(|key|)} Meet-in-the-Middle reverse decoder.
 *
 * <p>Reverse decoding requires each outer slot to be either fixed-width ({@code UUID}, {@code char})
 * or separated from the interior by a separator containing an anchor character absent from that
 * slot's canonical scalar alphabet. Advancing from both ends must converge on a single meeting
 * slot, proving injectivity with zero backtracking and allowing one unbounded {@link String} (or
 * delimiter-overlapping scalar) in any position.
 */
@Internal
public final class KeyTemplate {

  private static final Step[] EMPTY_STEPS = new Step[0];
  private static final char[] EMPTY_CHARS = new char[0];

  private final int slotCount;
  private final int minLength;
  private final int meetingSlot;
  private final Step[] leftSteps;
  private final Step[] rightSteps;
  private final int[] slotToParam;
  private final String rawPattern;
  private final String[] literals;
  private final int initialCapacity;
  private final @Nullable ScalarCodec meetingCodec;
  private final boolean @Nullable [] canBeContainer;

  private KeyTemplate(
    String rawPattern,
    String[] literals,
    int[] slotToParam,
    boolean @Nullable [] canBeContainer,
    Step[] leftSteps,
    Step[] rightSteps,
    int meetingSlot,
    int minSlotLength,
    @Nullable ScalarCodec meetingCodec
  ) {
    this.rawPattern = rawPattern;
    this.literals = literals;
    this.slotToParam = slotToParam;
    this.canBeContainer = canBeContainer;
    this.leftSteps = leftSteps;
    this.rightSteps = rightSteps;
    this.meetingSlot = meetingSlot;
    this.meetingCodec = meetingCodec;
    this.slotCount = slotToParam.length;

    int literalLength = 0;
    for (String literal : literals) {
      literalLength += literal.length();
    }
    this.minLength = literalLength + minSlotLength;
    this.initialCapacity = literalLength + slotCount * 8;
  }

  /** Returns the template's leading literal segment. */
  public String leadingLiteral() {
    return literals[0];
  }

  /** Whether this template supports reverse decoding. */
  public boolean isReversible() {
    return meetingCodec != null;
  }

  /**
   * Whether a value of {@code type} can be an array, {@link Collection}, or {@link Map} at
   * runtime. Final non-container classes and primitives return {@code false} so template and
   * concat formatters skip runtime container checks statically.
   *
   * @param type the parameter type
   * @return {@code true} if a runtime container check is required
   */
  public static boolean canBeContainer(Class<?> type) {
    return !type.isPrimitive() && (isContainerType(type) || !Modifier.isFinal(type.getModifiers()));
  }

  /** Whether {@code value} is an array, {@link Collection}, or {@link Map}. */
  public static boolean isContainer(Object value) {
    return value.getClass().isArray() || value instanceof Collection<?> || value instanceof Map<?, ?>;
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

  /**
   * Compiles a template with full forward formatting and Meet-in-the-Middle reverse decoding for a
   * programmatic loader whose slot order matches the argument array.
   *
   * @param pattern   the canonical pattern identity
   * @param literals  the {@code k + 1} template literals (for collapsed prefix, {@code [prefix, ""]})
   * @param slotTypes the resolved type of each slot in template order
   * @return the compiled bidirectional template
   * @throws IllegalStateException if any slot type is unsupported or the delimiters are ambiguous
   */
  public static KeyTemplate compile(KeyPattern pattern, String[] literals, Class<?>[] slotTypes) {
    int[] identity = new int[slotTypes.length];
    for (int i = 0; i < identity.length; i++) {
      identity[i] = i;
    }
    return compile(pattern, literals, slotTypes, identity);
  }

  /**
   * Compiles a template with full forward formatting and Meet-in-the-Middle reverse decoding.
   *
   * @param pattern     the canonical pattern identity
   * @param literals    the {@code k + 1} template literals (for collapsed prefix, {@code [prefix, ""]})
   * @param paramTypes  the method's resolved parameter types
   * @param slotToParam maps each template slot index to its method parameter index
   * @return the compiled bidirectional template
   * @throws IllegalStateException if any slot type is unsupported or the delimiters are ambiguous
   */
  public static KeyTemplate compile(KeyPattern pattern, String[] literals, Class<?>[] paramTypes, int[] slotToParam) {
    int slotCount = slotToParam.length;
    int minSlotLength = 0;
    ScalarCodec[] codecs = new ScalarCodec[slotCount];
    for (int i = 0; i < slotCount; i++) {
      Class<?> type = paramTypes[slotToParam[i]];
      ScalarCodec codec = ScalarCodec.of(type);
      if (codec == null) {
        throw new IllegalStateException(
          "pattern '" +
            CacheKeysPolicy.formatForLog(pattern.raw()) +
            "' slot {" +
            i +
            "} has unsupported type " +
            type.getName() +
            "; supply an explicit KeyDecoder instead"
        );
      }
      codecs[i] = codec;
      minSlotLength += Math.max(1, codec.fixedLength);
    }

    int left = 0;
    int right = slotCount - 1;
    List<Step> leftSteps = new ArrayList<>(Math.max(0, slotCount - 1));
    List<Step> rightSteps = new ArrayList<>(Math.max(0, slotCount - 1));
    while (left < right) {
      Step fromLeft = step(slotToParam[left], codecs[left], literals[left + 1], true);
      if (fromLeft != null) {
        leftSteps.add(fromLeft);
        left++;
        continue;
      }
      Step fromRight = step(slotToParam[right], codecs[right], literals[right], false);
      if (fromRight != null) {
        rightSteps.add(fromRight);
        right--;
        continue;
      }
      throw ambiguousError(pattern, left, codecs[left], literals[left + 1], right, codecs[right], literals[right]);
    }

    // Every ScalarCodec type is non-container, so forward formatting skips runtime container checks.
    return new KeyTemplate(
      pattern.raw(),
      literals.clone(),
      slotToParam.clone(),
      null,
      leftSteps.isEmpty() ? EMPTY_STEPS : leftSteps.toArray(Step[]::new),
      rightSteps.isEmpty() ? EMPTY_STEPS : rightSteps.toArray(Step[]::new),
      slotToParam[left],
      minSlotLength,
      codecs[left]
    );
  }

  /**
   * Compiles a forward-only template formatter when an explicit {@link KeyDecoder} owns reverse
   * decoding.
   *
   * @param pattern     the canonical pattern identity
   * @param literals    the {@code k + 1} template literals
   * @param paramTypes  the method's resolved parameter types
   * @param slotToParam maps each template slot index to its method parameter index
   * @return the forward-only compiled template
   * @throws IllegalStateException if any slot has a statically guaranteed container type
   */
  public static KeyTemplate compileForward(
    KeyPattern pattern,
    String[] literals,
    Class<?>[] paramTypes,
    int[] slotToParam
  ) {
    int slotCount = slotToParam.length;
    boolean[] canBeContainer = null;
    for (int i = 0; i < slotCount; i++) {
      Class<?> type = paramTypes[slotToParam[i]];
      if (isContainerType(type)) {
        throw new IllegalStateException(
          "pattern '" +
            CacheKeysPolicy.formatForLog(pattern.raw()) +
            "' slot {" +
            i +
            "} has container type " +
            type.getName() +
            "; supply key with an explicit String expression alongside decoder"
        );
      }
      if (canBeContainer(type)) {
        if (canBeContainer == null) {
          canBeContainer = new boolean[slotCount];
        }
        canBeContainer[i] = true;
      }
    }

    return new KeyTemplate(
      pattern.raw(),
      literals.clone(),
      slotToParam.clone(),
      canBeContainer,
      EMPTY_STEPS,
      EMPTY_STEPS,
      -1,
      slotCount,
      null
    );
  }

  /**
   * Formats one invocation's arguments into the flat cache key without SpEL.
   *
   * @param args   the invocation arguments
   * @param method the owning method, for error messages
   * @param role   diagnostic attribute label
   * @return the formatted non-blank business key
   * @throws IllegalStateException when any slot is {@code null}, a container, or blank (except
   *                               single-space {@code char}/{@link Character})
   */
  public String format(@Nullable Object[] args, Method method, String role) {
    StringBuilder out = new StringBuilder(initialCapacity);
    for (int i = 0; i < slotCount; i++) {
      out.append(literals[i]);
      Object value = args[slotToParam[i]];
      if (value == null) {
        throw slotError(method, role, i, "null");
      }
      if (canBeContainer != null && canBeContainer[i] && isContainer(value)) {
        throw slotError(method, role, i, "a container (" + value.getClass().getName() + ")");
      }
      if (value instanceof Character ch) {
        out.append(ch.charValue());
        continue;
      }
      String text = value instanceof String s ? s : String.valueOf(value);
      if (text.isBlank()) {
        throw slotError(method, role, i, "blank");
      }
      out.append(text);
    }
    return out.append(literals[slotCount]).toString();
  }

  /**
   * Decodes one flat business key into parameter-ordered arguments, returning {@code null} when the
   * key does not match this template or any slot fails canonical round-trip parsing.
   *
   * @param key the business cache key
   * @return parameter-ordered decoded arguments (all non-null), or {@code null} on mismatch
   */
  public Object @Nullable [] decode(String key) {
    ScalarCodec centerCodec = Objects.requireNonNull(meetingCodec, "forward-only template cannot decode");
    if (key.length() < minLength || !key.startsWith(literals[0])) {
      return null;
    }
    String tail = literals[slotCount];
    if (!tail.isEmpty() && !key.endsWith(tail)) {
      return null;
    }

    int end = key.length() - tail.length();
    int cursor = literals[0].length();
    Object[] args = new Object[slotCount];

    for (Step step : leftSteps) {
      int sepStart;
      if (step.fixedLength > 0) {
        sepStart = cursor + step.fixedLength;
      } else {
        int anchor = key.indexOf(step.anchorChar, cursor);
        if (anchor < 0) {
          return null;
        }
        sepStart = anchor - step.anchorOffset;
      }
      String sep = step.separator;
      if (sepStart <= cursor || sepStart + sep.length() >= end || !key.regionMatches(sepStart, sep, 0, sep.length())) {
        return null;
      }
      Object decoded = decodeSlice(step.codec, key, cursor, sepStart);
      if (decoded == null) {
        return null;
      }
      args[step.paramIndex] = decoded;
      cursor = sepStart + sep.length();
    }

    for (Step step : rightSteps) {
      int slotStart;
      int sepStart;
      String sep = step.separator;
      if (step.fixedLength > 0) {
        slotStart = end - step.fixedLength;
        sepStart = slotStart - sep.length();
      } else {
        int anchor = key.lastIndexOf(step.anchorChar, end - 1);
        if (anchor < 0) {
          return null;
        }
        sepStart = anchor - step.anchorOffset;
        slotStart = sepStart + sep.length();
      }
      if (sepStart <= cursor || slotStart >= end || !key.regionMatches(sepStart, sep, 0, sep.length())) {
        return null;
      }
      Object decoded = decodeSlice(step.codec, key, slotStart, end);
      if (decoded == null) {
        return null;
      }
      args[step.paramIndex] = decoded;
      end = sepStart;
    }

    if (cursor >= end) {
      return null;
    }
    Object center = decodeSlice(centerCodec, key, cursor, end);
    if (center == null) {
      return null;
    }
    args[meetingSlot] = center;
    return args;
  }

  private static @Nullable Object decodeSlice(ScalarCodec codec, String key, int start, int end) {
    if (codec.fixedLength == 1) {
      return end - start == 1 ? Character.valueOf(key.charAt(start)) : null;
    }
    return codec.decode(key.substring(start, end));
  }

  private static boolean isContainerType(Class<?> type) {
    return type.isArray() || Collection.class.isAssignableFrom(type) || Map.class.isAssignableFrom(type);
  }

  private IllegalStateException slotError(Method method, String role, int slot, String detail) {
    return new IllegalStateException(
      role +
        " template '" +
        CacheKeysPolicy.formatForLog(rawPattern) +
        "' slot {" +
        slot +
        "} resolved to " +
        detail +
        " for " +
        method
    );
  }

  private static @Nullable Step step(int paramIndex, ScalarCodec codec, String separator, boolean fromLeft) {
    if (codec.fixedLength > 0) {
      return new Step(paramIndex, codec.fixedLength, -1, '\0', separator, codec);
    }
    int length = separator.length();
    for (int offset = 0; offset < length; offset++) {
      int index = fromLeft ? offset : length - 1 - offset;
      char ch = separator.charAt(index);
      if (!codec.alphabet.contains(ch)) {
        return new Step(paramIndex, 0, index, ch, separator, codec);
      }
    }
    return null;
  }

  private static IllegalStateException ambiguousError(
    KeyPattern pattern,
    int left,
    ScalarCodec leftCodec,
    String leftSep,
    int right,
    ScalarCodec rightCodec,
    String rightSep
  ) {
    return new IllegalStateException(
      "template '" +
        CacheKeysPolicy.formatForLog(pattern.raw()) +
        "' is ambiguous between slot {" +
        left +
        "} (" +
        leftCodec.boxedType.getSimpleName() +
        ", separator '" +
        CacheKeysPolicy.formatForLog(leftSep) +
        "') and slot {" +
        right +
        "} (" +
        rightCodec.boxedType.getSimpleName() +
        ", separator '" +
        CacheKeysPolicy.formatForLog(rightSep) +
        "'); use a delimiter outside the slot's character alphabet, limit unbounded Strings to one slot, or supply an explicit KeyDecoder"
    );
  }

  private record Step(
    int paramIndex,
    int fixedLength,
    int anchorOffset,
    char anchorChar,
    String separator,
    ScalarCodec codec
  ) {}

  /**
   * Reversible scalar codec pairing a canonical parser with the exact output character alphabet of
   * {@link String#valueOf(Object)}.
   *
   * <p>Covers the 17 supported JDK scalar types (primitives and wrappers included) and canonical
   * enums whose every constant satisfies {@code name().equals(toString())}. Non-canonical spellings
   * such as {@code "01"}, {@code "+1"}, {@code "-0"}, Arabic-Indic digits, uppercase or short
   * UUIDs, padded numbers, {@code "1.0d"}, {@code "PT60S"}, and {@code "12:00:00"} are rejected by
   * the round-trip equality check.
   */
  static final class ScalarCodec {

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
      entry(String.class, 0, ALL_CHARS, slice -> slice.isBlank() ? null : slice),
      entry(Character.class, 1, ALL_CHARS, slice -> slice.charAt(0)),
      entry(Boolean.class, 0, BOOL_CHARS, ScalarCodec::parseBoolean),
      entry(Byte.class, 0, INT_CHARS, canonical(Byte::valueOf)),
      entry(Short.class, 0, INT_CHARS, canonical(Short::valueOf)),
      entry(Integer.class, 0, INT_CHARS, canonical(Integer::valueOf)),
      entry(Long.class, 0, INT_CHARS, canonical(Long::valueOf)),
      entry(Float.class, 0, FLOAT_CHARS, canonical(Float::valueOf)),
      entry(Double.class, 0, FLOAT_CHARS, canonical(Double::valueOf)),
      entry(BigInteger.class, 0, INT_CHARS, canonical(BigInteger::new)),
      entry(BigDecimal.class, 0, DECIMAL_CHARS, canonical(BigDecimal::new)),
      entry(UUID.class, 36, UUID_CHARS, canonical(UUID::fromString)),
      entry(LocalDate.class, 0, DATE_CHARS, canonical(LocalDate::parse)),
      entry(LocalTime.class, 0, TIME_CHARS, canonical(LocalTime::parse)),
      entry(LocalDateTime.class, 0, DATE_TIME_CHARS, canonical(LocalDateTime::parse)),
      entry(Instant.class, 0, INSTANT_CHARS, canonical(Instant::parse)),
      entry(Duration.class, 0, DURATION_CHARS, canonical(Duration::parse))
    );

    final int fixedLength;
    final Class<?> boxedType;
    final CharAlphabet alphabet;
    private final Function<String, @Nullable Object> decoder;

    private ScalarCodec(
      Class<?> boxedType,
      int fixedLength,
      CharAlphabet alphabet,
      Function<String, @Nullable Object> decoder
    ) {
      this.boxedType = boxedType;
      this.fixedLength = fixedLength;
      this.alphabet = alphabet;
      this.decoder = decoder;
    }

    /** Resolves the reversible codec for {@code type}, or {@code null} when unsupported. */
    static @Nullable ScalarCodec of(Class<?> type) {
      Class<?> boxed = box(type);
      ScalarCodec builtIn = BUILT_IN.get(boxed);
      if (builtIn != null) {
        return builtIn;
      }
      return boxed.isEnum() ? forEnum(boxed) : null;
    }

    /** Decodes one slice strictly under canonical round-trip equality. */
    @Nullable
    Object decode(String slice) {
      return fixedLength > 0 && slice.length() != fixedLength ? null : decoder.apply(slice);
    }

    private static Function<String, @Nullable Object> canonical(Function<String, @Nullable Object> parser) {
      return slice -> {
        try {
          Object decoded = parser.apply(slice);
          return decoded != null && String.valueOf(decoded).equals(slice) ? decoded : null;
        } catch (RuntimeException malformed) {
          return null;
        }
      };
    }

    private static @Nullable Object parseBoolean(String value) {
      if ("true".equals(value)) {
        return Boolean.TRUE;
      }
      return "false".equals(value) ? Boolean.FALSE : null;
    }

    private static Map.Entry<Class<?>, ScalarCodec> entry(
      Class<?> type,
      int fixedLength,
      CharAlphabet alphabet,
      Function<String, @Nullable Object> decoder
    ) {
      return Map.entry(type, new ScalarCodec(type, fixedLength, alphabet, decoder));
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
      Map<String, Enum<?>> constantsByName = Map.copyOf(lookup);
      return new ScalarCodec(enumType, 0, chars.build(), slice -> constantsByName.get(slice));
    }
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
