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
package io.github.hyshmily.zeta.worker.detection.lifecycle;

/**
 * The striped set of cool-down wheels: one independent wheel and one advancing thread per
 * configured cooling thread.
 *
 * <p>A key is assigned to a wheel by its hash, so scheduling and evaluation of one key are always
 * serialized by that wheel while different wheels advance in parallel. Each wheel owns its share of
 * the links, locks and wakeups; there is no shared queue (design decisions: worker cooling).
 *
 * <p>The wheel count is a power of two, so the selection is a mask and — because the registry's
 * stripe array is a larger power of two — the wheel is selected by a subset of the stripe's low hash
 * bits. Each wheel therefore owns {@code stripeCount / wheelCount} disjoint stripes, all keys of one
 * wheel fall on those stripes, and a stripe belongs to exactly one wheel. Two cooling threads never
 * contend for the same stripe lock, and a key's slot in the hash space decides both its wheel and its
 * stripe consistently.
 */
public final class CoolingWheels {

  /** Most wheels a configuration may ask for; keeps the alignment bounded. */
  private static final int MAX_WHEELS = 128;

  private final TimerWheel[] wheels;
  private final int mask;

  /**
   * Creates the striped wheels over the aligned wheel count.
   *
   * @param count number of advancing threads (one wheel each), at least 1
   */
  public CoolingWheels(int count) {
    int wheelCount = alignPowerOfTwo(count);
    this.wheels = new TimerWheel[wheelCount];
    for (int i = 0; i < wheelCount; i++) {
      wheels[i] = new TimerWheel();
    }
    this.mask = wheelCount - 1;
  }

  /**
   * Rounds a configured wheel count up to the next power of two within {@code [1, 128]}. Masked
   * selection is what keeps the wheels disjoint from each other on the registry's stripe locks: a
   * non-power-of-two count needs a modulo, and its residues do not line up with the stripe's low
   * hash bits, so two wheels would share a stripe.
   *
   * @param count the configured wheel count
   * @return the aligned count, a power of two
   */
  public static int alignPowerOfTwo(int count) {
    int clamped = Math.max(1, Math.min(MAX_WHEELS, count));
    return (clamped & (clamped - 1)) == 0 ? clamped : Integer.highestOneBit(clamped - 1) << 1;
  }

  /**
   * Selects the wheel that owns a key.
   *
   * @param spreadHash the key's spread hash, shared with the registry's stripe selection
   * @return the owning wheel
   */
  TimerWheel select(int spreadHash) {
    return wheels[spreadHash & mask];
  }

  /**
   * The wheel a thread advances.
   *
   * @param index the wheel index, below {@link #size()}
   * @return the wheel
   */
  TimerWheel wheel(int index) {
    return wheels[index];
  }

  /** @return the number of wheels (and advancing threads) */
  public int size() {
    return wheels.length;
  }

  /** @return checks currently linked across every wheel */
  public int scheduledCount() {
    int total = 0;
    for (TimerWheel wheel : wheels) {
      total += wheel.scheduledCount();
    }
    return total;
  }

  /** Wakes every advancing thread; used by shutdown. */
  void signalAll() {
    for (TimerWheel wheel : wheels) {
      wheel.signal();
    }
  }
}
