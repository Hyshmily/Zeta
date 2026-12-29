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
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Compiled flat-key template providing zero-SpEL forward formatting and, when reversible, an
 * {@code O(|key|)} Meet-in-the-Middle reverse decoder.
 *
 * <p>Reverse decoding requires each outer slot to be either fixed-width ({@code UUID}, {@code char})
 * or separated from the interior by a separator containing an anchor character absent from that
 * slot's {@link ScalarCodec} alphabet. Advancing from both ends must converge on a single meeting
 * slot, proving injectivity with zero backtracking and allowing one unbounded {@link String} (or
 * delimiter-overlapping scalar) in any position.
 */
@Internal
public final class KeyTemplate {

  private static final Step[] EMPTY_STEPS = new Step[0];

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
      minSlotLength += Math.max(1, codec.fixedLength());
    }

    int left = 0;
    int right = slotCount - 1;
    List<Step> leftSteps = new ArrayList<>(Math.max(0, slotCount - 1));
    List<Step> rightSteps = new ArrayList<>(Math.max(0, slotCount - 1));
    while (left < right) {
      Step fromLeft = stepLeft(slotToParam[left], codecs[left], literals[left + 1]);
      if (fromLeft != null) {
        leftSteps.add(fromLeft);
        left++;
        continue;
      }
      Step fromRight = stepRight(slotToParam[right], codecs[right], literals[right]);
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
      if (type.isArray() || Collection.class.isAssignableFrom(type) || Map.class.isAssignableFrom(type)) {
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
      if (ScalarCodec.canBeContainer(type)) {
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
        throw new IllegalStateException(
          role +
            " template '" +
            CacheKeysPolicy.formatForLog(rawPattern) +
            "' slot {" +
            i +
            "} resolved to null for " +
            method
        );
      }
      if (canBeContainer != null && canBeContainer[i] && ScalarCodec.isContainer(value)) {
        throw new IllegalStateException(
          role +
            " template '" +
            CacheKeysPolicy.formatForLog(rawPattern) +
            "' slot {" +
            i +
            "} resolved to a container (" +
            value.getClass().getName() +
            ") for " +
            method
        );
      }
      if (value instanceof String text) {
        if (text.isBlank()) {
          throw blankSlotException(method, role, i);
        }
        out.append(text);
      } else if (value instanceof Character ch) {
        out.append(ch.charValue());
      } else {
        String text = String.valueOf(value);
        if (text.isBlank()) {
          throw blankSlotException(method, role, i);
        }
        out.append(text);
      }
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
      Object decoded =
        step.fixedLength == 1
          ? Character.valueOf(key.charAt(cursor))
          : step.codec.decode(key.substring(cursor, sepStart));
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
      Object decoded =
        step.fixedLength == 1
          ? Character.valueOf(key.charAt(slotStart))
          : step.codec.decode(key.substring(slotStart, end));
      if (decoded == null) {
        return null;
      }
      args[step.paramIndex] = decoded;
      end = sepStart;
    }

    if (cursor >= end) {
      return null;
    }
    Object center =
      centerCodec.fixedLength() == 1
        ? end - cursor == 1
          ? Character.valueOf(key.charAt(cursor))
          : null
        : centerCodec.decode(key.substring(cursor, end));
    if (center == null) {
      return null;
    }
    args[meetingSlot] = center;
    return args;
  }

  /** Whether this template supports reverse decoding. */
  public boolean isReversible() {
    return meetingCodec != null;
  }

  /** Returns the canonical pattern spelling. */
  public String pattern() {
    return rawPattern;
  }

  private IllegalStateException blankSlotException(Method method, String role, int slot) {
    return new IllegalStateException(
      role +
        " template '" +
        CacheKeysPolicy.formatForLog(rawPattern) +
        "' slot {" +
        slot +
        "} resolved to blank for " +
        method
    );
  }

  private static @Nullable Step stepLeft(int paramIndex, ScalarCodec codec, String rightSeparator) {
    if (codec.fixedLength() > 0) {
      return new Step(paramIndex, codec.fixedLength(), -1, '\0', rightSeparator, codec);
    }
    for (int i = 0; i < rightSeparator.length(); i++) {
      char ch = rightSeparator.charAt(i);
      if (!codec.canContainChar(ch)) {
        return new Step(paramIndex, 0, i, ch, rightSeparator, codec);
      }
    }
    return null;
  }

  private static @Nullable Step stepRight(int paramIndex, ScalarCodec codec, String leftSeparator) {
    if (codec.fixedLength() > 0) {
      return new Step(paramIndex, codec.fixedLength(), -1, '\0', leftSeparator, codec);
    }
    for (int i = leftSeparator.length() - 1; i >= 0; i--) {
      char ch = leftSeparator.charAt(i);
      if (!codec.canContainChar(ch)) {
        return new Step(paramIndex, 0, i, ch, leftSeparator, codec);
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
        leftCodec.type().getSimpleName() +
        ", separator '" +
        CacheKeysPolicy.formatForLog(leftSep) +
        "') and slot {" +
        right +
        "} (" +
        rightCodec.type().getSimpleName() +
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
}
