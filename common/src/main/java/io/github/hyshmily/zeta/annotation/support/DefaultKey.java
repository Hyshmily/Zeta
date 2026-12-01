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

import io.github.hyshmily.zeta.util.Internal;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.*;
import org.jspecify.annotations.Nullable;

/**
 * Canonical string encoding of a default cache key used when an annotated method declares no
 * explicit {@code key} expression.
 *
 * <p><b>Format.</b>
 *
 * <pre>
 * key                ::= "[]" | "[" part ("," part)* "]"
 * part(null)         ::= "n"
 * part(String)       ::= "s" length ":" text
 * part(Character)    ::= "c1:" char
 * part(CharSequence) ::= "q" length ":" text
 * part(Byte)         ::= "B:" text
 * part(Short)        ::= "S:" text
 * part(Integer)      ::= "I:" text
 * part(Long)         ::= "J:" text
 * part(Float)        ::= "F:" text
 * part(Double)       ::= "D:" text
 * part(BigInteger)   ::= "N:" text
 * part(BigDecimal)   ::= "E:" text
 * part(UUID)         ::= "U:" text
 * part(Boolean)      ::= "Z:" text
 * part(Iterable)     ::= "l[" (part ("," part)*)? "]"
 * part(Set)          ::= "t[" (sorted-part ("," sorted-part)*)? "]"
 * part(Map)          ::= "m[" (sorted-entry ("," sorted-entry)*)? "]"
 * sorted-entry       ::= part "=" part
 * part(array)        ::= "a" component "[" (part ("," part)*)? "]"
 * part(other)        ::= "o" length ":" text      (the value's String.valueOf)
 * </pre>
 *
 * <p>{@code length} is the UTF-16 code-unit count of {@code text}; {@code component} is {@code O}
 * for a reference array and the JVM primitive letter ({@code B S I J F D C Z}) for a primitive
 * array. Every part is self-delimiting so no delimiter inside a value can shift an argument
 * boundary, and type tags keep {@code Integer 1}, {@code Long 1}, and {@code String "1"} distinct.
 * A {@link Set} is canonicalized by sorting its encoded element text and a {@link Map} by sorting
 * its encoded entries, whereas a {@link List} or any other {@link Iterable} preserves iteration
 * order. Map entries carry their own {@code =}, so a key or value that renders as another entry's
 * text cannot be mistaken for it.
 *
 * <p><b>Limits.</b> A container is rejected above {@value #MAX_ELEMENTS} total elements or
 * {@value #MAX_DEPTH} nesting levels so malformed or unbounded arguments fail fast instead of
 * allocating multi-megabyte keys. A self-referential container is rejected on the step that
 * re-enters it. Non-array, non-collection objects are rendered via
 * {@link String#valueOf(Object)}; declare an explicit key when two such values must not collide.
 */
@Internal
public final class DefaultKey {

  private static final int MAX_DEPTH = 16;
  private static final int MAX_ELEMENTS = 1024;

  /** Prevents instantiation of this utility class. */
  private DefaultKey() {
    throw new AssertionError("No DefaultKey instances");
  }

  /**
   * Encodes one invocation's arguments without a key prefix.
   *
   * @param args the invocation arguments; must not be {@code null}
   * @return the canonical key string, or {@code null} when a top-level element is {@code null}
   * @throws IllegalStateException if container depth exceeds {@value #MAX_DEPTH} or total elements
   *                               exceed {@value #MAX_ELEMENTS}
   */
  public static @Nullable String encode(Object[] args) {
    return encode("", args);
  }

  /**
   * Encodes one invocation's arguments under an already resolved key prefix.
   *
   * @param prefix the physical namespace prefix ({@code cache + delimiter}); must not be {@code null}
   * @param args   the invocation arguments; must not be {@code null}
   * @return the physical key string, or {@code null} when a top-level element is {@code null}
   * @throws IllegalStateException if container depth exceeds {@value #MAX_DEPTH} or total elements
   *                               exceed {@value #MAX_ELEMENTS}
   */
  public static @Nullable String encode(String prefix, Object[] args) {
    Objects.requireNonNull(prefix, "prefix must not be null");
    Objects.requireNonNull(args, "args must not be null");

    int length = args.length;
    if (length == 0) {
      return prefix + "[]";
    }
    if (length == 1) {
      Object only = args[0];
      return only == null ? null : encodeSingle(prefix, only);
    }

    StringBuilder key = new StringBuilder(prefix.length() + length * 24 + 8).append(prefix).append('[');
    Encoder encoder = null;
    for (int i = 0; i < length; i++) {
      if (i > 0) {
        key.append(',');
      }
      Object argument = args[i];
      if (argument == null) {
        return null;
      }
      if (!appendFastScalar(key, argument)) {
        if (encoder == null) {
          encoder = new Encoder();
        }
        encoder.appendPart(key, argument, 0);
      }
    }
    return key.append(']').toString();
  }

  /**
   * Encodes one explicitly selected value under an already resolved key prefix.
   *
   * @param prefix the physical namespace prefix ({@code cache + delimiter}); must not be {@code null}
   * @param value  the value to encode; {@code null} encodes as the null part
   * @return the physical key string
   * @throws IllegalStateException if container depth exceeds {@value #MAX_DEPTH} or total elements
   *                               exceed {@value #MAX_ELEMENTS}
   */
  public static String encodeSingle(String prefix, @Nullable Object value) {
    Objects.requireNonNull(prefix, "prefix must not be null");

    if (value == null) {
      return prefix + "[n]";
    }
    Class<?> clazz = value.getClass();
    if (clazz == String.class) {
      String string = (String) value;
      return prefix + "[s" + string.length() + ':' + string + ']';
    }
    if (clazz == Long.class) {
      // The cast keeps the concat on the (String, long) recipe: a boxed Object argument would
      // allocate a temporary String through String.valueOf(Object).
      return prefix + "[J:" + ((Long) value).longValue() + ']';
    }
    if (clazz == Integer.class) {
      return prefix + "[I:" + ((Integer) value).intValue() + ']';
    }
    if (clazz == UUID.class) {
      return prefix + "[U:" + value + ']';
    }
    if (clazz == Boolean.class) {
      return (Boolean) value ? prefix + "[Z:true]" : prefix + "[Z:false]";
    }

    StringBuilder key = new StringBuilder(prefix.length() + 32).append(prefix).append('[');
    new Encoder().appendPart(key, value, 0);
    return key.append(']').toString();
  }

  /**
   * Appends the encoding of a value whose part needs no traversal state: the five reference types
   * with a fixed tag, and nothing else.
   *
   * <p>{@code null} is encoded as the null part by {@link #appendPart} before this method runs;
   * only non-null values arrive here.
   *
   * @param target the destination buffer
   * @param value  the non-null value to encode
   * @return {@code true} when the value was written
   */
  private static boolean appendFastScalar(StringBuilder target, Object value) {
    Class<?> clazz = value.getClass();
    if (clazz == String.class) {
      appendText(target, 's', (String) value);
      return true;
    }
    if (clazz == Long.class) {
      target.append("J:").append(((Long) value).longValue());
      return true;
    }
    if (clazz == Integer.class) {
      target.append("I:").append(((Integer) value).intValue());
      return true;
    }
    if (clazz == UUID.class) {
      target.append("U:").append(value);
      return true;
    }
    if (clazz == Boolean.class) {
      target.append((Boolean) value ? "Z:true" : "Z:false");
      return true;
    }
    return false;
  }

  /**
   * Appends a length-prefixed text token ({@code <tag><length>:<text>}) to the target buffer.
   *
   * @param target the destination buffer
   * @param tag    the single-character type tag
   * @param text   the character sequence to encode
   */
  private static void appendText(StringBuilder target, char tag, CharSequence text) {
    target.append(tag).append(text.length()).append(':').append(text);
  }

  /**
   * Stateful recursive encoder that enforces container depth and total element budgets for a single
   * key encoding pass.
   */
  private static final class Encoder {

    private int remainingElements = MAX_ELEMENTS;

    /** The depth-1 container, recorded without allocating an ancestor stack. */
    private @Nullable Object rootContainer;

    /** Containers at depth {@code >= 2}, allocated only when the traversal actually nests. */
    private Object @Nullable [] ancestors;

    /**
     * Appends the canonical encoding of a single value to {@code target}.
     *
     * @param target the destination buffer
     * @param value  the value to encode, or {@code null}
     * @param depth  the current container nesting depth
     */
    private void appendPart(StringBuilder target, @Nullable Object value, int depth) {
      if (value == null) {
        target.append('n');
        return;
      }
      if (appendFastScalar(target, value)) {
        return;
      }
      if (value instanceof Set<?> set) {
        appendSet(target, set, depth + 1);
      } else if (value instanceof Map<?, ?> map) {
        appendMap(target, map, depth + 1);
      } else if (value instanceof Iterable<?> iterable) {
        appendIterable(target, iterable, depth + 1);
      } else if (value.getClass().isArray()) {
        appendArray(target, value, depth + 1);
      } else {
        appendColdPart(target, value);
      }
    }

    /**
     * Appends every scalar whose tag is not on the hot path, plus the {@code CharSequence} and
     * {@code Object} fallbacks.
     *
     * @param target the destination buffer
     * @param value  the non-null value to encode
     */
    private static void appendColdPart(StringBuilder target, Object value) {
      Class<?> clazz = value.getClass();
      if (clazz == Double.class) {
        appendDouble(target, (Double) value);
      } else if (clazz == Float.class) {
        appendFloat(target, (Float) value);
      } else if (clazz == Short.class) {
        target.append("S:").append(((Short) value).shortValue());
      } else if (clazz == Byte.class) {
        target.append("B:").append(((Byte) value).byteValue());
      } else if (clazz == BigInteger.class) {
        target.append("N:").append(value);
      } else if (clazz == BigDecimal.class) {
        target.append("E:").append(value);
      } else if (clazz == Character.class) {
        target.append("c1:").append(((Character) value).charValue());
      } else if (value instanceof CharSequence sequence) {
        appendText(target, 'q', sequence);
      } else {
        appendText(target, 'o', String.valueOf(value));
      }
    }

    private static void appendDouble(StringBuilder target, double value) {
      // Normalize -0.0d to 0.0d so signed zeros encode identically.
      target.append("D:").append(value == 0.0d ? 0.0d : value);
    }

    private static void appendFloat(StringBuilder target, float value) {
      // Normalize -0.0f to 0.0f so signed zeros encode identically.
      target.append("F:").append(value == 0.0f ? 0.0f : value);
    }

    /**
     * Appends an order-independent encoding of a {@link Set} by sorting its encoded element parts.
     *
     * <p>The size is checked before the first element is encoded: a set larger than the remaining
     * budget can never fit, whatever its elements encode to. Sorting the encoded text — never the
     * elements themselves — keeps one canonical order for every element type: two encoders, or an
     * encoding rebuilt by another process, must agree that {@code Set.of(2L, 10L)} renders as
     * {@code t[J:10,J:2]}.
     *
     * @param target the destination buffer
     * @param set    the set to encode
     * @param depth  the nesting depth of this set
     */
    private void appendSet(StringBuilder target, Set<?> set, int depth) {
      checkDepth(depth);
      pushContainer(set, depth);
      int size = set.size();
      if (size > remainingElements) {
        throw tooManyElements();
      }
      if (size == 0) {
        target.append("t[]");
        return;
      }
      consumeElements(size);
      List<String> encoded = new ArrayList<>(size);
      StringBuilder buffer = new StringBuilder();
      for (Object element : set) {
        buffer.setLength(0);
        appendPart(buffer, element, depth);
        encoded.add(buffer.toString());
      }
      encoded.sort(null);
      appendSortedParts(target, 't', encoded);
    }

    /**
     * Appends an order-independent encoding of a {@link Map}: every entry is rendered as {@code
     * key=value} and the encoded entries are sorted.
     *
     * <p>Without this shape a map would fall through to {@link String#valueOf(Object)}, whose text
     * is neither order-independent nor type-preserving: {@code Map.of("a", 1)} and {@code Map.of("a",
     * "1")} would share one entry, and two JVMs could disagree about the entry order of the same
     * immutable map, so a synced put and a cross-node invalidation would address different keys.
     *
     * @param target the destination buffer
     * @param map    the map to encode
     * @param depth  the nesting depth of this map
     */
    private void appendMap(StringBuilder target, Map<?, ?> map, int depth) {
      checkDepth(depth);
      pushContainer(map, depth);
      int size = map.size();
      if (size > remainingElements) {
        throw tooManyElements();
      }
      if (size == 0) {
        target.append("m[]");
        return;
      }
      consumeElements(size);
      List<String> encoded = new ArrayList<>(size);
      StringBuilder buffer = new StringBuilder();
      for (Map.Entry<?, ?> entry : map.entrySet()) {
        buffer.setLength(0);
        appendPart(buffer, entry.getKey(), depth);
        buffer.append('=');
        appendPart(buffer, entry.getValue(), depth);
        encoded.add(buffer.toString());
      }
      encoded.sort(null);
      appendSortedParts(target, 'm', encoded);
    }

    /**
     * Appends a sorted container body as {@code <tag>[part,part,...]}.
     *
     * @param target  the destination buffer
     * @param tag     the container tag ({@code 't'} for a set, {@code 'm'} for a map)
     * @param encoded the sorted element texts
     */
    private static void appendSortedParts(StringBuilder target, char tag, List<String> encoded) {
      target.append(tag).append('[');
      for (int i = 0, size = encoded.size(); i < size; i++) {
        if (i > 0) {
          target.append(',');
        }
        target.append(encoded.get(i));
      }
      target.append(']');
    }

    /**
     * Appends an order-preserving encoding of an {@link Iterable}.
     *
     * @param target   the destination buffer
     * @param iterable the iterable to encode
     * @param depth    the nesting depth of this iterable
     */
    private void appendIterable(StringBuilder target, Iterable<?> iterable, int depth) {
      checkDepth(depth);
      pushContainer(iterable, depth);
      if (iterable instanceof Collection<?> collection && collection.size() > remainingElements) {
        // A collection that cannot fit the remaining budget fails before the first element is
        // encoded, whatever its elements would expand to.
        throw tooManyElements();
      }
      target.append("l[");
      if (iterable instanceof List<?> list && iterable instanceof RandomAccess) {
        for (int i = 0, size = list.size(); i < size; i++) {
          consumeElements(1);
          if (i > 0) {
            target.append(',');
          }
          appendPart(target, list.get(i), depth);
        }
      } else {
        boolean first = true;
        for (Object element : iterable) {
          consumeElements(1);
          if (!first) {
            target.append(',');
          }
          first = false;
          appendPart(target, element, depth);
        }
      }
      target.append(']');
    }

    /**
     * Appends an order-preserving encoding of a primitive or reference array.
     *
     * @param target the destination buffer
     * @param array  the array object to encode
     * @param depth  the nesting depth of this array
     */
    private void appendArray(StringBuilder target, Object array, int depth) {
      checkDepth(depth);
      if (array instanceof Object[] values) {
        pushContainer(values, depth);
        consumeElements(values.length);
        target.append("aO[");
        for (int i = 0; i < values.length; i++) {
          if (i > 0) {
            target.append(',');
          }
          appendPart(target, values[i], depth);
        }
        target.append(']');
        return;
      }

      if (array instanceof int[] values) {
        consumeElements(values.length);
        target.append("aI[");
        appendInts(target, values);
      } else if (array instanceof long[] values) {
        consumeElements(values.length);
        target.append("aJ[");
        appendLongs(target, values);
      } else if (array instanceof byte[] values) {
        consumeElements(values.length);
        target.append("aB[");
        appendBytes(target, values);
      } else if (array instanceof short[] values) {
        consumeElements(values.length);
        target.append("aS[");
        appendShorts(target, values);
      } else if (array instanceof double[] values) {
        consumeElements(values.length);
        target.append("aD[");
        appendDoubles(target, values);
      } else if (array instanceof float[] values) {
        consumeElements(values.length);
        target.append("aF[");
        appendFloats(target, values);
      } else if (array instanceof char[] values) {
        consumeElements(values.length);
        target.append("aC[");
        appendChars(target, values);
      } else if (array instanceof boolean[] values) {
        consumeElements(values.length);
        target.append("aZ[");
        appendBooleans(target, values);
      } else {
        throw new AssertionError("Unexpected array type: " + array.getClass().getName());
      }
      target.append(']');
    }

    private static void appendInts(StringBuilder target, int[] values) {
      for (int i = 0; i < values.length; i++) {
        if (i > 0) {
          target.append(',');
        }
        target.append("I:").append(values[i]);
      }
    }

    private static void appendLongs(StringBuilder target, long[] values) {
      for (int i = 0; i < values.length; i++) {
        if (i > 0) {
          target.append(',');
        }
        target.append("J:").append(values[i]);
      }
    }

    private static void appendBytes(StringBuilder target, byte[] values) {
      for (int i = 0; i < values.length; i++) {
        if (i > 0) {
          target.append(',');
        }
        target.append("B:").append(values[i]);
      }
    }

    private static void appendShorts(StringBuilder target, short[] values) {
      for (int i = 0; i < values.length; i++) {
        if (i > 0) {
          target.append(',');
        }
        target.append("S:").append(values[i]);
      }
    }

    private static void appendDoubles(StringBuilder target, double[] values) {
      for (int i = 0; i < values.length; i++) {
        if (i > 0) {
          target.append(',');
        }
        appendDouble(target, values[i]);
      }
    }

    private static void appendFloats(StringBuilder target, float[] values) {
      for (int i = 0; i < values.length; i++) {
        if (i > 0) {
          target.append(',');
        }
        appendFloat(target, values[i]);
      }
    }

    private static void appendChars(StringBuilder target, char[] values) {
      for (int i = 0; i < values.length; i++) {
        if (i > 0) {
          target.append(',');
        }
        target.append("c1:").append(values[i]);
      }
    }

    private static void appendBooleans(StringBuilder target, boolean[] values) {
      for (int i = 0; i < values.length; i++) {
        if (i > 0) {
          target.append(',');
        }
        target.append(values[i] ? "Z:true" : "Z:false");
      }
    }

    /**
     * Records one container as an ancestor for cycle detection. The depth-1 container is kept in a
     * plain field, so a flat array, set, map or iterable allocates nothing; the ancestor array is
     * created on the first nested container and each depth slot is overwritten by the next sibling
     * subtree.
     *
     * @param container the container being entered
     * @param depth     its nesting depth ({@code >= 1})
     * @throws IllegalStateException when the container is one of its own ancestors
     */
    private void pushContainer(Object container, int depth) {
      if (depth == 1) {
        rootContainer = container;
        return;
      }
      Object[] stack = ancestors;
      if (stack == null) {
        stack = new Object[MAX_DEPTH + 1];
        ancestors = stack;
      }
      if (container == rootContainer) {
        throw selfReference();
      }
      for (int i = 2; i < depth; i++) {
        if (stack[i] == container) {
          throw selfReference();
        }
      }
      stack[depth] = container;
    }

    private static IllegalStateException selfReference() {
      return new IllegalStateException(
        "default cache key contains a self-referential container; declare an explicit key"
      );
    }

    /**
     * Ensures the current container nesting depth does not exceed {@link #MAX_DEPTH}.
     *
     * @param depth the container nesting depth to validate
     * @throws IllegalStateException if {@code depth} exceeds {@link #MAX_DEPTH}
     */
    private static void checkDepth(int depth) {
      if (depth > MAX_DEPTH) {
        throw new IllegalStateException(
          "default cache key exceeds " + MAX_DEPTH + " nested levels; declare an explicit key"
        );
      }
    }

    /**
     * Deducts {@code count} elements from the remaining element budget.
     *
     * @param count the non-negative number of elements to consume
     * @throws IllegalStateException if deducting {@code count} would exceed {@link #MAX_ELEMENTS}
     */
    private void consumeElements(int count) {
      if (count > remainingElements) {
        throw tooManyElements();
      }
      remainingElements -= count;
    }

    /**
     * Builds the one budget-exceeded failure shared by the pre-check and the running deduction.
     *
     * @return the exception to throw
     */
    private static IllegalStateException tooManyElements() {
      return new IllegalStateException(
        "default cache key exceeds " + MAX_ELEMENTS + " elements; declare an explicit key"
      );
    }
  }
}
