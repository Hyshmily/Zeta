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
package io.github.hyshmily.zeta.util;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.atomic.AtomicLong;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * High-throughput clock source caching {@link System#currentTimeMillis()} on a background daemon
 * thread (5 ms cadence) to avoid per-read JNI calls on hot paths.
 *
 * <p><b>Lifecycle &amp; fallback.</b> Started via {@link #start()} or
 * {@link #registerLifecycleUser()} and stopped once the last lifecycle owner calls
 * {@link #releaseLifecycleUser()}. If the ticker is interrupted or dies unexpectedly, it backs off
 * for 1 second before resuming or restarting; reads seamlessly fall back to
 * {@link System#currentTimeMillis()} clamped to the monotonic floor so time never steps backwards.
 *
 * <p><b>Clock axes.</b> Use {@link #monotonicMillis()} for every duration-based decision — elapsed
 * time, timeouts, TTL deadlines — and {@link #currentTimeMillis()} only where the value must be
 * comparable outside this JVM: time-sortable version stamps and message trace IDs.
 */
@Internal
@Slf4j
public final class TimeSource {

  private static final long NANOS_PER_MILLI = 1_000_000L;
  private static final long STOP_JOIN_TIMEOUT_MS = 200L;
  private static final long RESTART_BACKOFF_MS = 1_000L;
  private static final long TICK_MS = 5L;

  /**
   * Largest forward wall-clock jump (beyond elapsed monotonic time) adopted verbatim; larger leaps
   * are slewed at twice real-time speed until the cached clock catches up.
   */
  private static final long MAX_FORWARD_JUMP_MS = 5_000L;

  /** Wall-clock and monotonic anchors captured at class load so monotonic values stay readable. */
  private static final long BOOT_WALL_MS = System.currentTimeMillis();
  private static final long BOOT_NANO = System.nanoTime();

  /** CAS handle for the sign-encoded {@link #currentMillis} clock word. */
  private static final VarHandle CURRENT_MILLIS;

  static {
    try {
      CURRENT_MILLIS = MethodHandles.lookup().findStaticVarHandle(TimeSource.class, "currentMillis", long.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /**
   * Sign-encoded cached wall clock and ticker state:
   * <ul>
   *   <li>{@code > 0} (running): cached wall clock (one volatile read).</li>
   *   <li>{@code == 0} (frozen): reads return {@link #frozenWallMs}.</li>
   *   <li>{@code < 0} (stopped): {@code ~rawFloor}, where {@code rawFloor} is the last
   *       wall-clock floor; reads fall back to {@code max(rawFloor, System.currentTimeMillis())}.</li>
   * </ul>
   */
  private static volatile long currentMillis = ~System.currentTimeMillis();

  /**
   * Monotonic anchor of the last fallback advance. Every fallback read measures its elapsed budget
   * from this instant, so concurrent readers share one slew ramp instead of each granting itself a
   * fresh 2x step.
   */
  private static final AtomicLong lastFallbackNanos = new AtomicLong(BOOT_NANO);

  /** Synthetic frozen wall-clock reading returned while {@link #currentMillis} is {@code 0L}. */
  private static volatile long frozenWallMs = 0L;

  /** Synthetic frozen monotonic reading, or {@link Long#MIN_VALUE} when live. */
  private static volatile long frozenMonoMs = Long.MIN_VALUE;

  /** Currently installed ticker thread, or {@code null} when stopped. */
  private static volatile @Nullable Thread clockThread;

  /** Number of active lifecycle owners (Spring contexts) sharing the JVM-global ticker. */
  @GuardedBy("TimeSource.class")
  private static int lifecycleUsers = 0;

  /** Cumulative ticker start attempts for diagnostics. */
  @GuardedBy("TimeSource.class")
  private static int startAttempts = 0;

  /** Prevents instantiation of this static utility class. */
  private TimeSource() {
    throw new AssertionError("No TimeSource instances");
  }

  /**
   * Returns the current wall-clock time in epoch milliseconds.
   *
   * <p>Reads a single volatile field when the ticker is running; falls back to
   * {@link System#currentTimeMillis()} clamped to the monotonic floor when stopped or during a
   * restart backoff.
   *
   * @return epoch milliseconds (wall clock, monotonically non-decreasing)
   */
  public static long currentTimeMillis() {
    long cached = currentMillis;
    return cached > 0L ? cached : fallbackOrFrozen(cached);
  }

  /** Dispatches non-positive {@link #currentMillis} encodings between frozen and stopped fallback. */
  private static long fallbackOrFrozen(long cached) {
    return cached == 0L ? frozenWallMs : fallbackCurrentTimeMillis(cached);
  }

  /**
   * Advances the stopped-state floor for one read and publishes it.
   *
   * <p>The budget is measured from the shared anchor and applied through
   * {@link #advanceRawFloor}, capping any jump at twice the elapsed time and publishing only via
   * CAS so concurrent callers share one slew ramp without moving the clock backwards (design
   * decisions: time source).
   *
   * @param cached the stopped encoding read before this call, {@code ~rawFloor}
   * @return a positive wall-clock reading, never below the previous floor
   */
  private static long fallbackCurrentTimeMillis(long cached) {
    long wallNow = System.currentTimeMillis();
    long nowNanos = System.nanoTime();
    for (;;) {
      long prevNanos = lastFallbackNanos.get();
      long elapsedMs = Math.max(0L, (nowNanos - prevNanos) / NANOS_PER_MILLI);
      long rawFloor = ~cached;
      long nextFloor = advanceRawFloor(rawFloor, wallNow, elapsedMs);
      if (nextFloor <= rawFloor) {
        return Math.max(1L, rawFloor);
      }
      long witness = (long) CURRENT_MILLIS.compareAndExchange(cached, ~nextFloor);
      if (witness == cached) {
        lastFallbackNanos.compareAndSet(prevNanos, nowNanos);
        return Math.max(1L, nextFloor);
      }
      if (witness > 0L) {
        return witness;
      }
      if (witness == 0L) {
        return frozenWallMs;
      }
      cached = witness;
    }
  }

  /**
   * Returns a monotonic millisecond timestamp immune to wall-clock/NTP jumps, anchored near the
   * wall clock at JVM startup. Use for every elapsed-time, interval and absolute-deadline
   * calculation.
   *
   * @return monotonic timestamp in milliseconds
   */
  public static long monotonicMillis() {
    long frozen = frozenMonoMs;
    return frozen != Long.MIN_VALUE ? frozen : BOOT_WALL_MS + (System.nanoTime() - BOOT_NANO) / NANOS_PER_MILLI;
  }

  /**
   * Starts the background clock-cache daemon thread if not already running or in restart backoff.
   * Idempotent and thread-safe.
   */
  @SuppressWarnings("java:S1181")
  public static synchronized void start() {
    // clockThread != null also covers the 1s backoff while a dying ticker still owns the slot.
    if (currentMillis >= 0L || clockThread != null) {
      return;
    }
    if (++startAttempts == 1) {
      log.info("TimeSource clock-cache thread starting");
    } else {
      log.info("TimeSource clock-cache thread restarted (attempt #{})", startAttempts);
    }
    try {
      Thread ticker = new ZetaThreadFactory("zeta-timesource").newThread(TimeSource::runTicker);
      ticker.setUncaughtExceptionHandler((thread, failure) -> {
        log.error("TimeSource thread terminated unexpectedly, will restart after 1s.", failure);
        restartWithBackoff();
      });
      clockThread = ticker;
      // Publish a fresh running timestamp synchronously before starting the thread so callers
      // never observe a stale boot/pre-backoff value before the first tick.
      publishRunning();
      ticker.start();
    } catch (Throwable e) {
      clockThread = null;
      publishStopped();
      throw e;
    }
  }

  /**
   * Registers a lifecycle owner (e.g., an application context) and ensures the ticker is running.
   * Paired with {@link #releaseLifecycleUser()}.
   */
  public static void registerLifecycleUser() {
    synchronized (TimeSource.class) {
      lifecycleUsers++;
      start();
    }
  }

  /**
   * Releases a lifecycle owner and stops the ticker once the last owner departs. Runs the thread
   * interrupt and bounded join outside the class monitor to avoid blocking a recovering ticker.
   */
  public static void releaseLifecycleUser() {
    boolean lastOwner;
    synchronized (TimeSource.class) {
      // Ignore unmatched releases so a directly started ticker is not stopped unexpectedly.
      if (lifecycleUsers <= 0) {
        return;
      }
      lastOwner = --lifecycleUsers == 0;
    }
    if (lastOwner) {
      stopTicker();
    }
  }

  /**
   * Freezes {@link #currentTimeMillis()} and {@link #monotonicMillis()} at the supplied readings.
   *
   * <p>Encoding the frozen state as {@code currentMillis == 0L} keeps the running read path a
   * single volatile load and sign check.
   *
   * @param wallMs synthetic wall-clock reading (clamped to {@code >= 1L})
   * @param monoMs synthetic monotonic reading
   */
  @Internal
  public static synchronized void freeze(long wallMs, long monoMs) {
    // Publish both frozen readings before flipping currentMillis to the 0L sentinel.
    frozenWallMs = Math.max(1L, wallMs);
    frozenMonoMs = monoMs;
    currentMillis = 0L;
  }

  /**
   * Clears any active freeze and restores live readings. A lifecycle owner registered while the
   * clock was frozen starts the ticker here so the owner does not inherit a stopped clock.
   */
  @Internal
  public static synchronized void unfreeze() {
    long now = Math.max(1L, System.currentTimeMillis());
    lastFallbackNanos.set(System.nanoTime());
    frozenMonoMs = Long.MIN_VALUE;
    if (clockThread != null) {
      currentMillis = now;
    } else {
      currentMillis = ~now;
      if (lifecycleUsers > 0) {
        start();
      }
    }
  }

  /**
   * Stops any active ticker thread and resets all clock state to its stopped initial form.
   */
  @Internal
  public static void resetClock() {
    Thread ticker;
    synchronized (TimeSource.class) {
      lifecycleUsers = 0;
      ticker = clockThread;
      clockThread = null;
      frozenWallMs = 0L;
      frozenMonoMs = Long.MIN_VALUE;
      currentMillis = ~Math.max(1L, System.currentTimeMillis());
      lastFallbackNanos.set(System.nanoTime());
      startAttempts = 0;
    }
    if (ticker != null && ticker != Thread.currentThread()) {
      ticker.interrupt();
      try {
        ticker.join(STOP_JOIN_TIMEOUT_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Main daemon ticker loop updating {@link #currentMillis} every {@link #TICK_MS} ms, recovering
   * in place from unexpected interrupts after a backoff.
   */
  private static void runTicker() {
    long lastTickNanos = System.nanoTime();
    while (clockThread == Thread.currentThread()) {
      long cached = currentMillis;
      if (cached < 0L) {
        return;
      }
      if (cached > 0L) {
        lastTickNanos = advanceTick(cached, lastTickNanos);
      } else {
        lastTickNanos = System.nanoTime();
      }
      try {
        Thread.sleep(TICK_MS);
      } catch (InterruptedException ignored) {
        if (currentMillis < 0L || clockThread != Thread.currentThread()) {
          return;
        }
        if (currentMillis == 0L) {
          lastTickNanos = System.nanoTime();
          continue;
        }
        // Unexpected interrupt: fall back during backoff and re-arm this thread in place.
        if (!resumeAfterBackoff()) {
          return;
        }
        // Reset anchor so the backoff wait is not counted as elapsed tick time.
        lastTickNanos = System.nanoTime();
      }
    }
  }

  /**
   * Computes one cached-clock tick with monotonic clamping against backward NTP jumps and
   * 2x-realtime slewing for excessive forward leaps, publishing via CAS so it never overwrites a
   * concurrent stop transition.
   *
   * @param cached        the positive cached value read at the start of the iteration
   * @param lastTickNanos the monotonic anchor carrying sub-millisecond remainder from prior ticks
   * @return the advanced monotonic anchor
   */
  private static long advanceTick(long cached, long lastTickNanos) {
    // Sample wall clock first so any pause between reads inflates elapsedMs equally and does not
    // misclassify a real pause as an implausible forward leap.
    long wallNow = System.currentTimeMillis();
    long nowNanos = System.nanoTime();
    long elapsedMs = Math.max(0L, (nowNanos - lastTickNanos) / NANOS_PER_MILLI);
    // Preserve sub-millisecond remainder so 5ms ticks do not systematically under-measure elapsed time.
    long nextAnchorNanos = lastTickNanos + elapsedMs * NANOS_PER_MILLI;

    long nextFloor = advanceRawFloor(cached, wallNow, elapsedMs);
    if (nextFloor > cached) {
      // Keep running sign positive; CAS prevents resurrecting a concurrently stopped clock.
      CURRENT_MILLIS.compareAndSet(cached, Math.max(1L, nextFloor));
    }
    return nextAnchorNanos;
  }

  /**
   * The one forward-jump rule shared by the ticker and the stopped-state fallback.
   *
   * <p>A leap within {@link #MAX_FORWARD_JUMP_MS} plus the elapsed time is real time and adopted
   * verbatim. A larger one is slewed at twice real time, so recovery from a clock step takes half
   * the step and a wall clock that jumped years ahead cannot make every subsequent TTL look already
   * expired.
   *
   * @param rawFloor  the last unshifted floor
   * @param wallNow   the current wall-clock reading
   * @param elapsedMs monotonic milliseconds since the previous advance
   * @return the new floor, never below {@code rawFloor}
   */
  private static long advanceRawFloor(long rawFloor, long wallNow, long elapsedMs) {
    if (wallNow <= rawFloor) {
      return rawFloor;
    }
    long delta = wallNow - rawFloor;
    if (delta <= MAX_FORWARD_JUMP_MS + elapsedMs) {
      return wallNow;
    }
    return Math.min(wallNow, rawFloor + elapsedMs * 2L);
  }

  /**
   * Transitions an unexpectedly terminating ticker to stopped, waits {@link #RESTART_BACKOFF_MS},
   * and installs a replacement via {@link #start()} if this thread still owns {@link #clockThread}.
   */
  @SuppressWarnings("java:S2142")
  private static void restartWithBackoff() {
    if (markStopped()) {
      // Clear any residual interrupt flag from the uncaught failure so the backoff sleep actually runs.
      if (Thread.interrupted()) {
        log.debug("Cleared residual interrupt flag before TimeSource restart backoff");
      }
      try {
        Thread.sleep(RESTART_BACKOFF_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      synchronized (TimeSource.class) {
        if (clockThread == Thread.currentThread()) {
          clockThread = null;
          start();
        }
      }
    }
  }

  /**
   * Suspends the ticker into wall-clock fallback for {@link #RESTART_BACKOFF_MS} after an
   * unexpected interrupt, then re-publishes running state if still owned by this thread.
   *
   * @return {@code true} if resumed; {@code false} if stopped or superseded during backoff
   */
  private static boolean resumeAfterBackoff() {
    if (markStopped()) {
      try {
        Thread.sleep(RESTART_BACKOFF_MS);
      } catch (InterruptedException ignored) {
        // stopTicker() interrupts to cut backoff short; ownership check below decides exit.
      }
      synchronized (TimeSource.class) {
        if (clockThread != Thread.currentThread()) {
          return false;
        }
        publishRunning();
        log.info("TimeSource clock-cache thread resumed after an unexpected interrupt");
        return true;
      }
    }
    return false;
  }

  /**
   * Stops the active ticker when no lifecycle owners remain, interrupting it and performing a
   * bounded join outside the class monitor.
   */
  private static void stopTicker() {
    Thread ticker;
    synchronized (TimeSource.class) {
      if (lifecycleUsers > 0) {
        return;
      }
      ticker = clockThread;
      clockThread = null;
      publishStopped();
    }
    if (ticker == null) {
      return;
    }
    ticker.interrupt();
    if (ticker != Thread.currentThread()) {
      try {
        ticker.join(STOP_JOIN_TIMEOUT_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Atomically encodes the stopped state if the calling thread still owns {@link #clockThread}. */
  private static synchronized boolean markStopped() {
    if (clockThread != Thread.currentThread()) {
      return false;
    }
    publishStopped();
    return true;
  }

  /** Extracts the monotonic wall-clock floor from either sign encoding of {@code cached}. */
  private static long rawFloor(long cached) {
    return cached > 0L ? cached : ~cached;
  }

  /**
   * Publishes the positive running state under the class monitor.
   *
   * <p>Publication uses a compare-and-set loop that only raises the cached floor, so it never
   * overwrites a higher floor published concurrently by a fallback read (design decisions: version
   * stamps).
   */
  @GuardedBy("TimeSource.class")
  private static void publishRunning() {
    if (currentMillis == 0L) {
      return;
    }
    long nowNanos = System.nanoTime();
    long prevNanos = lastFallbackNanos.getAndSet(nowNanos);
    long elapsedMs = Math.max(0L, (nowNanos - prevNanos) / NANOS_PER_MILLI);
    long nextFloor = advanceRawFloor(rawFloor(currentMillis), System.currentTimeMillis(), elapsedMs);
    publishFloorAtLeast(nextFloor);
  }

  /**
   * Publishes the bitwise-complemented stopped state while preserving the raw monotonic floor.
   *
   * <p>Only the value actually observed is transformed, so a fallback read that published a larger
   * floor in between is retried instead of overwritten. Lowering a stopped floor would let the next
   * read hand out a timestamp below one already returned.
   */
  @GuardedBy("TimeSource.class")
  private static void publishStopped() {
    // Re-anchor before the first fallback read: the stopped interval is not elapsed wall time the
    // slewed floor should be granted.
    lastFallbackNanos.set(System.nanoTime());
    for (;;) {
      long cached = currentMillis;
      if (cached <= 0L) {
        return;
      }
      if (CURRENT_MILLIS.compareAndSet(cached, ~cached)) {
        return;
      }
    }
  }

  /**
   * Raises the cached clock to at least {@code floor}, never lowering it.
   *
   * @param floor the raw monotonic floor to publish
   */
  private static void publishFloorAtLeast(long floor) {
    for (;;) {
      long cached = currentMillis;
      if (cached == 0L) {
        return;
      }
      long target = Math.max(1L, Math.max(rawFloor(cached), floor));
      if (cached == target) {
        return;
      }
      if (CURRENT_MILLIS.compareAndSet(cached, target)) {
        return;
      }
    }
  }
}
