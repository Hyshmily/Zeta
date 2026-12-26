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
package io.github.hyshmily.zeta.testkit.time;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

/**
 * Deterministic wall and monotonic clock forwarded to any {@link ClockControl} providers on the
 * classpath.
 */
public final class VirtualClock implements AutoCloseable {

  public static final long DEFAULT_MONO_MS = 1_000_000L;
  public static final long DEFAULT_WALL_MS = 1_760_000_000_000L;
  private static final long NANOS_PER_MILLI = 1_000_000L;

  private final AtomicBoolean closed = new AtomicBoolean();
  private final List<ClockControl> controls;
  private final long initialMonoNanos;
  private final long initialWallMs;
  private volatile long monoNanos;
  private volatile long wallMs;

  /** Creates a clock at default positive baselines bound to all {@link ClockControl} providers. */
  public VirtualClock() {
    this(DEFAULT_WALL_MS, DEFAULT_MONO_MS, loadControls());
  }

  /** Creates a clock at default positive baselines bound to a single {@link ClockControl}. */
  public VirtualClock(ClockControl control) {
    this(DEFAULT_WALL_MS, DEFAULT_MONO_MS, List.of(control));
  }

  private VirtualClock(long initialWallMs, long initialMonoMs, List<ClockControl> controls) {
    if (initialWallMs < 1L || initialMonoMs < 1L) {
      throw new IllegalArgumentException("Initial clock values must be positive");
    }
    this.initialWallMs = initialWallMs;
    this.initialMonoNanos = initialMonoMs * NANOS_PER_MILLI;
    this.wallMs = initialWallMs;
    this.monoNanos = initialMonoNanos;
    this.controls = controls;
    applyFreeze(wallMs, monoMillis());
  }

  /** Advances both axes by {@code delta}; the wall axis clamps at {@code >= 1 ms}, mono keeps nanos. */
  public synchronized void advance(Duration delta) {
    wallMs = Math.max(1L, wallMs + delta.toMillis());
    monoNanos += delta.toNanos();
    applyFreeze(wallMs, monoMillis());
  }

  /** Advances only the monotonic axis by {@code delta}, preserving sub-millisecond precision. */
  public synchronized void advanceMono(Duration delta) {
    monoNanos += delta.toNanos();
    applyFreeze(wallMs, monoMillis());
  }

  /** Shifts only the wall-clock axis by {@code delta} (positive or negative), clamped at {@code >= 1 ms}. */
  public synchronized void skewWall(Duration delta) {
    wallMs = Math.max(1L, wallMs + delta.toMillis());
    applyFreeze(wallMs, monoMillis());
  }

  /**
   * Pins the monotonic reading to an arbitrary millisecond value, including zero or negative
   * readings (used by tests that exercise pre-boot deadlines). {@link Long#MIN_VALUE} is rejected
   * because {@code TimeSource} reserves it for "not frozen".
   *
   * @param monoMillis the new monotonic reading in milliseconds
   */
  public synchronized void setMonoMillis(long monoMillis) {
    if (monoMillis == Long.MIN_VALUE) {
      throw new IllegalArgumentException("monoMillis must be > Long.MIN_VALUE");
    }
    monoNanos = Math.multiplyExact(monoMillis, NANOS_PER_MILLI);
    applyFreeze(wallMs, monoMillis());
  }

  /** Returns the current virtual wall-clock reading in milliseconds. */
  public long wallMillis() {
    return wallMs;
  }

  /** Returns the current virtual monotonic reading in milliseconds (floored toward negative infinity). */
  public long monoMillis() {
    return Math.floorDiv(monoNanos, NANOS_PER_MILLI);
  }

  /** Returns the current virtual monotonic reading in nanoseconds. */
  public long nanos() {
    return monoNanos;
  }

  /** Returns a nanosecond supplier tracking this clock's monotonic axis. */
  public LongSupplier nanoSource() {
    return this::nanos;
  }

  /**
   * Restores both axes to their initial values, calls {@link ClockControl#reset()} on each
   * provider, then re-applies the initial freeze so providers stay pinned to the restored values.
   */
  public synchronized void reset() {
    wallMs = initialWallMs;
    monoNanos = initialMonoNanos;
    controls.forEach(ClockControl::reset);
    applyFreeze(wallMs, monoMillis());
  }

  /** Clears any active freeze on each provider. Idempotent. */
  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    controls.forEach(ClockControl::clear);
  }

  private void applyFreeze(long wall, long mono) {
    for (ClockControl control : controls) {
      control.freeze(wall, mono);
    }
  }

  private static List<ClockControl> loadControls() {
    List<ClockControl> found = new ArrayList<>();
    for (ClockControl control : ServiceLoader.load(ClockControl.class)) {
      found.add(control);
    }
    if (found.isEmpty()) {
      ClockControl fallback = ReflectiveClockControl.probe();
      if (fallback != null) {
        found.add(fallback);
      }
    }
    return List.copyOf(found);
  }
}
