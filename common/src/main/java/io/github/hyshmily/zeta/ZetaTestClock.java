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
package io.github.hyshmily.zeta;

import com.github.benmanes.caffeine.cache.Ticker;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Deterministic clock for tests that freezes Zeta's internal clock axis and doubles as a Caffeine
 * {@link Ticker}.
 *
 * <p>Use in a try-with-resources block so {@link #close()} always restores live time:
 * <pre>{@code
 * try (ZetaTestClock clock = ZetaTestClock.fixed()) {
 *   // configure Zeta with clock.customizer()
 *   clock.advance(Duration.ofSeconds(30));
 * }
 * }</pre>
 */
public final class ZetaTestClock implements AutoCloseable, Ticker {

  private static final long DEFAULT_WALL_MILLIS = 1_767_225_600_000L;
  private static final long DEFAULT_MONO_MILLIS = 1_000L;

  private final ReentrantLock lock = new ReentrantLock();

  @GuardedBy("lock")
  private long wallMillis;

  @GuardedBy("lock")
  private long monoMillis;

  private volatile long publishedMonoMillis;

  private ZetaTestClock(long wallMillis, long monoMillis) {
    this.wallMillis = Math.max(1L, wallMillis);
    this.monoMillis = monoMillis;
    this.publishedMonoMillis = monoMillis;
    TimeSource.freeze(this.wallMillis, this.monoMillis);
  }

  /** Creates and installs a clock frozen at default synthetic wall and monotonic instants. */
  public static ZetaTestClock fixed() {
    return new ZetaTestClock(DEFAULT_WALL_MILLIS, DEFAULT_MONO_MILLIS);
  }

  /**
   * Creates and installs a clock frozen at the supplied wall and monotonic millisecond instants.
   *
   * @param wallMillis epoch wall-clock reading in milliseconds (clamped to {@code >= 1})
   * @param monoMillis monotonic reading in milliseconds
   * @return the installed test clock
   */
  public static ZetaTestClock fixed(long wallMillis, long monoMillis) {
    return new ZetaTestClock(wallMillis, monoMillis);
  }

  /**
   * Advances both wall and monotonic readings by {@code duration}.
   *
   * @param duration non-null, non-negative duration to advance
   * @return this clock
   */
  public ZetaTestClock advance(Duration duration) {
    Objects.requireNonNull(duration, "duration must not be null");
    if (duration.isNegative()) {
      throw new IllegalArgumentException("duration must not be negative, got " + duration);
    }
    return advanceMillis(duration.toMillis());
  }

  /**
   * Advances both wall and monotonic readings by {@code millis} milliseconds.
   *
   * @param millis non-negative milliseconds to advance
   * @return this clock
   */
  public ZetaTestClock advanceMillis(long millis) {
    if (millis < 0L) {
      throw new IllegalArgumentException("millis must not be negative, got " + millis);
    }
    lock.lock();
    try {
      wallMillis = saturatingAdd(wallMillis, millis);
      monoMillis = saturatingAdd(monoMillis, millis);
      publishedMonoMillis = monoMillis;
      TimeSource.freeze(wallMillis, monoMillis);
    } finally {
      lock.unlock();
    }
    return this;
  }

  /** Returns the current frozen wall-clock reading in milliseconds. */
  public long wallMillis() {
    lock.lock();
    try {
      return wallMillis;
    } finally {
      lock.unlock();
    }
  }

  /** Returns the current frozen monotonic reading in milliseconds. */
  public long monoMillis() {
    return publishedMonoMillis;
  }

  @Override
  public long read() {
    return TimeUnit.MILLISECONDS.toNanos(publishedMonoMillis);
  }

  /** Returns a {@link ZetaCacheCustomizer} attaching this clock as Caffeine's {@link Ticker}. */
  public ZetaCacheCustomizer customizer() {
    return builder -> builder.ticker(this);
  }

  @Override
  public void close() {
    TimeSource.unfreeze();
  }

  private static long saturatingAdd(long current, long delta) {
    return current >= 0L && delta > Long.MAX_VALUE - current ? Long.MAX_VALUE : current + delta;
  }
}
