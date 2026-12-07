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

import io.github.hyshmily.zeta.policy.KeyFormat;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * The key codec of one namespace: the physical prefix, the encoder used on the request path, and
 * the decoder used by background warming.
 *
 * <p>A {@link KeyFormat#TYPED} key delegates to {@link DefaultKey}; a {@link KeyFormat#PLAIN} key
 * appends the single scalar text directly after the delimiter without type locking, so two
 * declarations that produce the same text share one entry by design. An array has no text form of
 * its own, so a PLAIN single value that is an array keeps the type-locked content encoding: the
 * identity hash {@code Object.toString()} would otherwise mint a different key per JVM.
 *
 * <p>{@link ScalarType} defines the closed set of types a default key can round-trip, and each
 * type accepts exactly the text its encoder writes. Any type whose text representation is
 * unambiguous within a part is reversible: {@code String}, primitive and boxed integral types,
 * {@code Boolean}, {@code Character}, {@code BigInteger}, {@code BigDecimal}, and {@code UUID}.
 * Floating-point keys are excluded because {@code -0.0} and {@code 0.0} share an encoding and
 * {@code NaN} has no useful cache identity.
 */
@Internal
public final class KeyEncoding {

  private final String namespace;
  private final KeyFormat format;
  private final String physicalPrefix;

  /**
   * Creates a key codec for the given namespace and key format.
   *
   * @param namespace the logical cache namespace
   * @param format    the resolved key format
   */
  KeyEncoding(String namespace, KeyFormat format) {
    this.namespace = namespace;
    this.format = format;
    this.physicalPrefix = namespace + format.delimiter();
  }

  /**
   * Returns the logical cache namespace.
   *
   * @return the namespace name
   */
  public String namespace() {
    return namespace;
  }

  /**
   * Returns the resolved key format.
   *
   * @return the key format
   */
  public KeyFormat format() {
    return format;
  }

  /**
   * Returns the physical key prefix, including the format delimiter.
   *
   * @return the physical prefix
   */
  public String physicalPrefix() {
    return physicalPrefix;
  }

  /**
   * Encodes one explicitly selected key value under this namespace's physical prefix. Callers
   * guarantee {@code value} is non-null.
   *
   * @param value the non-null key value
   * @return the physical cache key
   */
  public String encodeSingle(Object value) {
    if (format == KeyFormat.TYPED) {
      return DefaultKey.encodeSingle(physicalPrefix, value);
    }
    if (value instanceof String string) {
      return physicalPrefix.concat(string);
    }
    if (value instanceof Long number) {
      // The cast keeps the PLAIN text on the (String, long) concat recipe instead of boxing the
      // value into a temporary String through String.valueOf(Object).
      return physicalPrefix + number.longValue();
    }
    if (value instanceof Integer number) {
      return physicalPrefix + number.intValue();
    }
    return value.getClass().isArray() ? DefaultKey.encodeSingle(physicalPrefix, value) : physicalPrefix + value;
  }

  /**
   * Encodes an invocation's full argument list as a default key under this namespace's prefix.
   *
   * @param args the non-null invocation arguments
   * @return the physical cache key, or {@code null} when a top-level argument is {@code null}
   * @throws IllegalStateException if this namespace uses {@link KeyFormat#PLAIN}
   */
  public @Nullable String encodeArgs(Object[] args) {
    if (format == KeyFormat.PLAIN) {
      throw new IllegalStateException(
        "PLAIN namespace '" + namespace + "' cannot use a default key; declare one explicit key or use TYPED"
      );
    }
    return DefaultKey.encode(physicalPrefix, args);
  }

  /**
   * Returns a decoder for a constant-key, zero-argument method: the key must equal the folded
   * physical key exactly.
   *
   * @param physicalKey the single physical key the method can load
   * @return a decoder that yields an empty argument array on an exact match
   */
  public Decoder constantDecoder(String physicalKey) {
    return key -> physicalKey.equals(key) ? ParameterBindings.EMPTY_ARGS : null;
  }

  /**
   * Returns a decoder for a single-argument method.
   *
   * @param type the declared parameter type
   * @return a decoder that parses the physical key back into a one-element argument array
   * @throws IllegalStateException if {@code type} is not a reversible {@link ScalarType}
   */
  public Decoder singleDecoder(Class<?> type) {
    ScalarType scalar = ScalarType.require(type);
    if (format == KeyFormat.PLAIN) {
      return physicalKey -> decodePlainSingle(physicalKey, scalar);
    }
    return new TypedDecoder(physicalPrefix, new ScalarType[] { scalar });
  }

  /**
   * Returns a decoder for a multi-argument default-key method in declared parameter order.
   *
   * @param parameterTypes the method's declared parameter types
   * @return a decoder that reconstructs the invocation argument array
   * @throws IllegalStateException if this namespace is {@link KeyFormat#PLAIN} or any parameter
   *                               type is not a reversible {@link ScalarType}
   */
  public Decoder argumentsDecoder(Class<?>[] parameterTypes) {
    if (format == KeyFormat.PLAIN) {
      throw new IllegalStateException("PLAIN namespace '" + namespace + "' cannot decode a multi-argument key");
    }
    if (parameterTypes.length == 0) {
      return constantDecoder(physicalPrefix + "[]");
    }
    ScalarType[] scalars = new ScalarType[parameterTypes.length];
    for (int i = 0; i < parameterTypes.length; i++) {
      scalars[i] = ScalarType.require(parameterTypes[i]);
    }
    return new TypedDecoder(physicalPrefix, scalars);
  }

  /**
   * Decodes a {@link KeyFormat#PLAIN} single-value physical key using the expected scalar type.
   *
   * @param physicalKey the physical key to decode
   * @param scalar      the expected scalar type
   * @return a one-element argument array, or {@code null} if the prefix or value does not match
   */
  private Object @Nullable [] decodePlainSingle(String physicalKey, ScalarType scalar) {
    if (!physicalKey.startsWith(physicalPrefix)) {
      return null;
    }
    Object value = scalar.parseSlice(physicalKey, physicalPrefix.length(), physicalKey.length());
    return value == null ? null : new Object[] { value };
  }

  /**
   * Decodes a physical cache key back into the argument array of the method that produced it.
   */
  @FunctionalInterface
  public interface Decoder {
    /**
     * Decodes a physical cache key.
     *
     * @param physicalKey the physical key to decode
     * @return the invocation arguments, or {@code null} when the key does not belong to this method
     */
    Object @Nullable [] decode(String physicalKey);
  }

  /**
   * The closed set of scalar types that a default key can encode and reversibly decode.
   *
   * <p>Each constant parses a slice of the physical key rather than a copied token, and each
   * accepts only canonical text: no leading {@code +}, no leading zero, no {@code -0}, no
   * alternate spelling of {@code true}/{@code false}, and a value inside the declared type's
   * range. A decoder that accepted more than the encoder writes would let a background load mint a
   * physical key that {@code @ZetaInvalidate} can never reproduce.
   */
  public enum ScalarType {
    STRING('s', String.class, null) {
      @Override
      @Nullable
      Object parseSlice(String text, int start, int end) {
        return text.substring(start, end);
      }
    },
    CHAR('c', Character.class, char.class) {
      @Override
      @Nullable
      Object parseSlice(String text, int start, int end) {
        return end - start == 1 ? text.charAt(start) : null;
      }
    },
    BOOLEAN('Z', Boolean.class, boolean.class) {
      @Override
      @Nullable
      Object parseSlice(String text, int start, int end) {
        int length = end - start;
        if (length == 4 && text.regionMatches(start, "true", 0, 4)) {
          return Boolean.TRUE;
        }
        if (length == 5 && text.regionMatches(start, "false", 0, 5)) {
          return Boolean.FALSE;
        }
        return null;
      }
    },
    INT('I', Integer.class, int.class) {
      @Override
      @Nullable
      Object parseSlice(String text, int start, int end) {
        Long value = CanonicalInt.parseSignedLong(text, start, end);
        return value != null && value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE ? value.intValue() : null;
      }
    },
    LONG('J', Long.class, long.class) {
      @Override
      @Nullable
      Object parseSlice(String text, int start, int end) {
        return CanonicalInt.parseSignedLong(text, start, end);
      }
    },
    SHORT('S', Short.class, short.class) {
      @Override
      @Nullable
      Object parseSlice(String text, int start, int end) {
        Long value = CanonicalInt.parseSignedLong(text, start, end);
        return value != null && value >= Short.MIN_VALUE && value <= Short.MAX_VALUE ? value.shortValue() : null;
      }
    },
    BYTE('B', Byte.class, byte.class) {
      @Override
      @Nullable
      Object parseSlice(String text, int start, int end) {
        Long value = CanonicalInt.parseSignedLong(text, start, end);
        return value != null && value >= Byte.MIN_VALUE && value <= Byte.MAX_VALUE ? value.byteValue() : null;
      }
    },
    BIG_INTEGER('N', BigInteger.class, null) {
      @Override
      @Nullable
      Object parseSlice(String text, int start, int end) {
        return CanonicalInt.isCanonicalSignedDecimal(text, start, end)
          ? new BigInteger(text.substring(start, end))
          : null;
      }
    },
    BIG_DECIMAL('E', BigDecimal.class, null) {
      @Override
      @Nullable
      Object parseSlice(String text, int start, int end) {
        if (start >= end) {
          return null;
        }
        String token = text.substring(start, end);
        try {
          BigDecimal value = new BigDecimal(token);
          return value.toString().equals(token) ? value : null;
        } catch (NumberFormatException invalid) {
          return null;
        }
      }
    },
    UUID('U', java.util.UUID.class, null) {
      @Override
      @Nullable
      Object parseSlice(String text, int start, int end) {
        return parseCanonicalUuid(text, start, end);
      }
    };

    private static final Map<Class<?>, ScalarType> BY_TYPE;

    static {
      Map<Class<?>, ScalarType> map = new HashMap<>(CollectionSizing.capacity(values().length));
      for (ScalarType type : values()) {
        map.put(type.boxedType, type);
        if (type.primitiveType != null) {
          map.put(type.primitiveType, type);
        }
      }
      BY_TYPE = Map.copyOf(map);
    }

    private final char tag;
    private final Class<?> boxedType;
    private final @Nullable Class<?> primitiveType;

    /**
     * Creates a scalar type descriptor.
     *
     * @param tag           the single-character part prefix used by {@link DefaultKey}
     * @param boxedType     the wrapper or reference class representing values at runtime
     * @param primitiveType the corresponding primitive class, or {@code null} if none exists
     */
    ScalarType(char tag, Class<?> boxedType, @Nullable Class<?> primitiveType) {
      this.tag = tag;
      this.boxedType = boxedType;
      this.primitiveType = primitiveType;
    }

    /**
     * Returns the single-character part prefix used by {@link DefaultKey}.
     *
     * @return the type tag character
     */
    public char tag() {
      return tag;
    }

    /**
     * Parses one complete part's raw text into a value of this scalar type.
     *
     * @param token the text following the type tag and separator
     * @return the parsed value, or {@code null} if {@code token} is not a canonical value
     */
    public @Nullable Object parse(String token) {
      return parseSlice(token, 0, token.length());
    }

    /**
     * Parses {@code text[start, end)} as a canonical value of this scalar type.
     *
     * @param text  the containing text
     * @param start the first character of the token
     * @param end   the exclusive end of the token
     * @return the parsed value, or {@code null} if the slice is not a canonical value
     */
    abstract @Nullable Object parseSlice(String text, int start, int end);

    /**
     * Resolves the {@link ScalarType} for a declared Java type.
     *
     * @param type the declared parameter or key type, or {@code null}
     * @return the matching scalar type, or {@code null} if the type is not reversible
     */
    public static @Nullable ScalarType of(@Nullable Class<?> type) {
      return type == null ? null : BY_TYPE.get(type);
    }

    /**
     * Resolves a reversible {@link ScalarType} for the given Java type or fails fast.
     *
     * @param type the declared parameter or key type
     * @return the matching scalar type
     * @throws IllegalStateException if {@code type} is not a reversible scalar type
     */
    public static ScalarType require(Class<?> type) {
      ScalarType scalar = of(type);
      if (scalar == null) {
        throw new IllegalStateException("unsupported reversible scalar key type: " + type.getName());
      }
      return scalar;
    }

    /**
     * Parses the canonical lowercase hyphenated form {@link UUID#toString()} produces.
     *
     * @param text  the containing text
     * @param start the first character of the token
     * @param end   the exclusive end of the token
     * @return the UUID, or {@code null} when the slice is not the canonical form
     */
    private static @Nullable UUID parseCanonicalUuid(String text, int start, int end) {
      if (
        end - start != 36 ||
        text.charAt(start + 8) != '-' ||
        text.charAt(start + 13) != '-' ||
        text.charAt(start + 18) != '-' ||
        text.charAt(start + 23) != '-'
      ) {
        return null;
      }
      long most = parseHex(text, start, start + 8);
      long second = parseHex(text, start + 9, start + 13);
      long third = parseHex(text, start + 14, start + 18);
      long fourth = parseHex(text, start + 19, start + 23);
      long least = parseHex(text, start + 24, start + 36);
      if ((most | second | third | fourth | least) < 0L) {
        return null;
      }
      return new UUID((most << 32) | (second << 16) | third, (fourth << 48) | least);
    }

    /**
     * Parses lowercase hexadecimal digits, rejecting every other character.
     *
     * @param text  the containing text
     * @param start the first digit
     * @param end   the exclusive end
     * @return the value, or {@code -1} when a character is not a lowercase hex digit
     */
    private static long parseHex(String text, int start, int end) {
      long value = 0L;
      for (int i = start; i < end; i++) {
        char ch = text.charAt(i);
        int nibble;
        if (ch >= '0' && ch <= '9') {
          nibble = ch - '0';
        } else if (ch >= 'a' && ch <= 'f') {
          nibble = ch - ('a' - 10);
        } else {
          return -1L;
        }
        value = (value << 4) | nibble;
      }
      return value;
    }
  }

  /**
   * Inverse of {@link DefaultKey}'s self-delimiting argument-list encoding for reversible scalar
   * parameters.
   */
  private static final class TypedDecoder implements Decoder {

    private final String openingPrefix;
    private final ScalarType[] types;

    /**
     * Creates a typed decoder for the given physical prefix and expected scalar parameter types.
     *
     * @param prefix the namespace physical prefix
     * @param types  the expected scalar types in parameter order
     */
    private TypedDecoder(String prefix, ScalarType[] types) {
      this.openingPrefix = prefix + '[';
      this.types = types;
    }

    /**
     * Decodes a {@link KeyFormat#TYPED} physical key into an argument array matching {@link #types}.
     *
     * @param physicalKey the physical key to decode
     * @return the decoded argument array, or {@code null} if the key does not match
     */
    @Override
    public Object @Nullable [] decode(String physicalKey) {
      if (!physicalKey.startsWith(openingPrefix)) {
        return null;
      }

      int length = physicalKey.length();
      int cursor = openingPrefix.length();
      Object[] values = new Object[types.length];

      for (int i = 0; i < types.length; i++) {
        if (i > 0) {
          if (cursor >= length || physicalKey.charAt(cursor) != ',') {
            return null;
          }
          cursor++;
        }
        ScalarType type = types[i];
        if (cursor >= length || physicalKey.charAt(cursor) != type.tag()) {
          return null;
        }
        int next = readPart(physicalKey, cursor, type, values, i);
        if (next < 0) {
          return null;
        }
        cursor = next;
      }

      return cursor + 1 == length && physicalKey.charAt(cursor) == ']' ? values : null;
    }

    /**
     * Reads one encoded part starting at its type tag and stores the decoded value into
     * {@code values[index]}.
     *
     * @param key    the full physical key
     * @param cursor the index of the part's type tag
     * @param type   the expected scalar type
     * @param values the destination argument array
     * @param index  the slot index to populate
     * @return the cursor immediately after the part, or {@code -1} if decoding fails
     */
    private static int readPart(String key, int cursor, ScalarType type, Object[] values, int index) {
      if (type == ScalarType.STRING) {
        return readString(key, cursor, values, index);
      }
      if (type == ScalarType.CHAR) {
        return readChar(key, cursor, values, index);
      }
      return readScalar(key, cursor, type, values, index);
    }

    /**
     * Reads a length-prefixed string part ({@code s<length>:<text>}).
     *
     * @param key    the full physical key
     * @param cursor the index of the {@code 's'} tag
     * @param values the destination argument array
     * @param index  the slot index to populate
     * @return the cursor immediately after the string text, or {@code -1} if malformed
     */
    private static int readString(String key, int cursor, Object[] values, int index) {
      int colon = key.indexOf(':', cursor + 1);
      if (colon < 0) {
        return -1;
      }
      int length = CanonicalInt.parse(key, cursor + 1, colon);
      int valueStart = colon + 1;
      if (length < 0 || length > key.length() - valueStart) {
        return -1;
      }
      int valueEnd = valueStart + length;
      values[index] = key.substring(valueStart, valueEnd);
      return valueEnd;
    }

    /**
     * Reads a character part ({@code c1:<char>}).
     *
     * @param key    the full physical key
     * @param cursor the index of the {@code 'c'} tag
     * @param values the destination argument array
     * @param index  the slot index to populate
     * @return the cursor immediately after the character value, or {@code -1} if malformed
     */
    private static int readChar(String key, int cursor, Object[] values, int index) {
      // cursor + 4 < key.length() keeps both the character at cursor + 3 and the delimiter the
      // caller expects after it inside the key; a part cut short as "c1:" would read past the end.
      if (!key.startsWith("c1:", cursor) || cursor + 4 >= key.length()) {
        return -1;
      }
      values[index] = key.charAt(cursor + 3);
      return cursor + 4;
    }

    /**
     * Reads a tag-colon-delimited scalar part ({@code <tag>:<token>}).
     *
     * @param key    the full physical key
     * @param cursor the index of the type tag
     * @param type   the expected scalar type
     * @param values the destination argument array
     * @param index  the slot index to populate
     * @return the cursor at the following delimiter ({@code ','} or {@code ']'}), or {@code -1}
     *         if malformed or unparseable
     */
    private static int readScalar(String key, int cursor, ScalarType type, Object[] values, int index) {
      if (cursor + 1 >= key.length() || key.charAt(cursor + 1) != ':') {
        return -1;
      }
      int valueStart = cursor + 2;
      int delimiter = findDelimiter(key, valueStart);
      if (delimiter < 0) {
        return -1;
      }
      Object parsed = type.parseSlice(key, valueStart, delimiter);
      if (parsed == null) {
        return -1;
      }
      values[index] = parsed;
      return delimiter;
    }

    /**
     * Finds the index of the next part delimiter ({@code ','} or {@code ']'}) starting at
     * {@code fromIndex}.
     *
     * @param key       the full physical key
     * @param fromIndex the index at which to start searching
     * @return the delimiter index, or {@code -1} if none is found
     */
    private static int findDelimiter(String key, int fromIndex) {
      for (int i = fromIndex; i < key.length(); i++) {
        char ch = key.charAt(i);
        if (ch == ',' || ch == ']') {
          return i;
        }
      }
      return -1;
    }
  }
}
