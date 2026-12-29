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

import org.jspecify.annotations.Nullable;

/**
 * Rebuilds method or loader arguments from a flat business cache key during background warming.
 *
 * <p>Return {@code null} when {@code key} does not match this decoder's format so the warming
 * thread treats it as a clean miss rather than a failure. Return an argument array matching the
 * target method's parameter count and resolved parameter types (or packed/expanded varargs tail)
 * when {@code key} decodes.
 *
 * <p>When referenced from {@code @ZetaCached(decoder = ...)}, Zeta resolves a unique Spring bean
 * of that type when present, or instantiates the class through an accessible no-arg constructor
 * otherwise.
 */
@FunctionalInterface
public interface KeyDecoder {
  /**
   * Decodes one flat business key into invocation arguments.
   *
   * @param key the business cache key to decode
   * @return the decoded arguments, or {@code null} when {@code key} does not match this decoder
   */
  @Nullable
  Object @Nullable [] decode(String key);

  /** Default annotation sentinel indicating no explicit {@link KeyDecoder} is configured. */
  final class None implements KeyDecoder {

    private None() {}

    @Override
    public @Nullable Object @Nullable [] decode(String key) {
      throw new UnsupportedOperationException("KeyDecoder.None is a sentinel and cannot decode keys");
    }
  }
}
