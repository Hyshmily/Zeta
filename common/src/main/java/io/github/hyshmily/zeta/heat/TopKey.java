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
package io.github.hyshmily.zeta.heat;

import java.util.Objects;

/**
 * One entry in a local top-K hot-key ranking snapshot returned by
 * {@link io.github.hyshmily.zeta.Zeta.Detector#localTopKeys(int)}.
 *
 * <p>A pure value projection of the local HeavyKeeper sketch: the business key exactly as the
 * caller wrote it and its decay-adjusted estimated access count, ordered by frequency in the
 * snapshot list. It carries no TTL, no lease and no write capability.
 *
 * @param key   the business key (non-null, non-blank)
 * @param count the decay-adjusted estimated access count (non-negative)
 */
public record TopKey(String key, long count) {
  /**
   * Compact constructor: rejects a null or blank key and a negative count, so every consumer can
   * dereference the key and treat the count as a frequency without re-checking.
   *
   * @throws NullPointerException     when {@code key} is {@code null}
   * @throws IllegalArgumentException when {@code key} is blank or {@code count} is negative
   */
  public TopKey {
    Objects.requireNonNull(key, "key must not be null");
    if (key.isBlank()) {
      throw new IllegalArgumentException("key must not be blank");
    }
    if (count < 0L) {
      throw new IllegalArgumentException("count must not be negative, got " + count);
    }
  }
}
