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
package io.github.hyshmily.zeta.cache;

import io.github.hyshmily.zeta.counter.TideSnapshot;

/**
 * Receives the keys a completed access-counter tide observed as actually read. The counter owns
 * the cadence; a consumer must only read the snapshot and must not retain it.
 */
@FunctionalInterface
public interface ReadObserver {
  /**
   * @param reads     the tide's counted keys and their counts (borrowed; valid over
   *                  {@code [0, size)}; must not be mutated or retained)
   * @param nowMonoMs one monotonic sample for the whole tide
   */
  void onReads(TideSnapshot reads, long nowMonoMs);

  /**
   * Observes one read that the application excluded from worker reporting, without waiting for a
   * tide. The default adapts it to the batch hook; an observer that owns per-key state may override
   * it to avoid the one-element snapshot.
   *
   * @param cacheKey  the physical key that was read
   * @param nowMonoMs one monotonic sample for this read
   */
  default void onRead(String cacheKey, long nowMonoMs) {
    onReads(new TideSnapshot(new String[] { cacheKey }, new long[] { 1L }, 1, 1L, 1L), nowMonoMs);
  }

  /** A no-op observer for deployments without a warm scheduler. */
  ReadObserver NONE = (reads, nowMonoMs) -> {};
}
