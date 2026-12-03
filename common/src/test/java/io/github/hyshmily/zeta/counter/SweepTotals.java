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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shared total assertion for the concurrent sweep tests.
 *
 * <p>Every add a drain observes is merged exactly once, but a drain is not a barrier: an add that
 * lands while the final sweep snapshots its map — or between the last drain and {@code destroy()}
 * — may not be in any delivered batch. The sum can therefore be short by exactly one increment. A
 * shortfall of two or more means adds were lost in bulk, and a surplus means an add was merged
 * twice; both fail here.
 */
final class SweepTotals {

  private SweepTotals() {}

  /**
   * Asserts that {@code actual} accounts for every injected increment except at most the last one.
   *
   * @param expected the number of increments the writers performed
   * @param actual   the sum of all delivered batch values
   */
  static void assertSweptOnce(long expected, long actual) {
    assertThat(actual).isBetween(expected - 1L, expected);
  }
}
