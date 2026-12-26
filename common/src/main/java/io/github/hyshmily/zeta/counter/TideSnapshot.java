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
package io.github.hyshmily.zeta.counter;

import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import java.util.HashMap;
import java.util.Map;

/**
 * One delivery cycle's counted keys, as a flat structure-of-arrays snapshot.
 *
 * <p>Deliberately not a {@code Map}: the counter rotates once per tide and, at the reporter's
 * 100k-key capacity, a boxed {@code Map} costs several megabytes of short-lived garbage every
 * window — the hash table, one {@code Long} per entry and the growth copies. Two arrays carry the
 * same information with no per-key object, and a consumer that only routes keys (counting
 * pipeline, sketch ingest, warm scheduler) never has to unbox.
 *
 * <p><b>Read-only ownership.</b> The arrays are freshly allocated for this snapshot and never
 * reused or mutated by the counter, so the terminal reporter may pass them straight into a read-only
 * shard batch without copying. Earlier consumers must not write to them or retain them past the
 * callback. Entries are valid over {@code [0, size)}; the tail, if any, is empty. A key may carry any
 * count, including zero (a key whose adds all landed in an earlier window); {@link #totalSum()}
 * counts only the positive ones.
 *
 * @param keys     counted keys, valid over {@code [0, size)}; never {@code null}
 * @param counts   counts parallel to {@code keys}, valid over {@code [0, size)}; never {@code null}
 * @param size     number of valid entries
 * @param totalSum sum of the positive counts in this window
 * @param windowMs measured monotonic accumulation window in milliseconds (positive)
 */
@Internal
public record TideSnapshot(String[] keys, long[] counts, int size, long totalSum, long windowMs) {
  private static final String[] EMPTY_KEYS = new String[0];
  private static final long[] EMPTY_COUNTS = new long[0];

  /**
   * The empty window: a zero-arrival observation, still carrying its measured window so a cadence
   * controller can score it.
   *
   * @param windowMs the measured window in milliseconds
   * @return an empty snapshot
   */
  public static TideSnapshot empty(long windowMs) {
    return new TideSnapshot(EMPTY_KEYS, EMPTY_COUNTS, 0, 0L, windowMs);
  }

  /** @return whether this window counted no keys */
  public boolean isEmpty() {
    return size == 0;
  }

  /**
   * A boxed copy of this snapshot, for an adapter that must hand a {@code Map} to an existing API
   * or for a test assertion. Allocates the table and boxes every count — never on the delivery
   * path.
   *
   * @return a new mutable map of the valid entries
   */
  public Map<String, Long> toMap() {
    Map<String, Long> boxed = new HashMap<>(CollectionSizing.capacity(size));
    for (int i = 0; i < size; i++) {
      boxed.put(keys[i], counts[i]);
    }
    return boxed;
  }
}
