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
package io.github.hyshmily.zeta.testkit.sync;

import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Deterministic barrier registry for staging thread interleavings without sleeps.
 *
 * <p>Named points are created lazily and stay open once released, so calling
 * {@link #release(String)} before a worker arrives never loses the signal.
 */
public final class RaceGate implements AutoCloseable {

  public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(5);

  private final ConcurrentHashMap<String, Point> points = new ConcurrentHashMap<>();
  private final AtomicBoolean closed = new AtomicBoolean();

  /** Records arrival at {@code point} and waits up to {@link #DEFAULT_TIMEOUT} for release. */
  public void arriveAndWait(String point) {
    arriveAndWait(point, DEFAULT_TIMEOUT);
  }

  /** Records arrival at {@code point} and waits up to {@code timeout} for release. */
  public void arriveAndWait(String point, Duration timeout) {
    Point gate = point(point);
    gate.arrive();
    if (closed.get()) {
      gate.latch.countDown();
    }
    try {
      if (!gate.latch.await(timeout.toNanos(), TimeUnit.NANOSECONDS)) {
        throw new AssertionError(
          "Timed out after " +
            timeout +
            " waiting at RaceGate point '" +
            point +
            "' (arrivals=" +
            gate.arrivals.get() +
            ")"
        );
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("Interrupted waiting at RaceGate point '" + point + "'", e);
    }
  }

  /** Waits up to {@link #DEFAULT_TIMEOUT} until at least {@code count} arrivals reach {@code point}. */
  public void awaitArrivals(String point, int count) {
    awaitArrivals(point, count, DEFAULT_TIMEOUT);
  }

  /** Waits up to {@code timeout} until at least {@code count} arrivals reach {@code point}. */
  public void awaitArrivals(String point, int count, Duration timeout) {
    Point gate = point(point);
    try {
      if (!gate.awaitArrivals(count, timeout)) {
        throw new AssertionError(
          "Timed out after " +
            timeout +
            " awaiting " +
            count +
            " arrivals at RaceGate point '" +
            point +
            "' (actual=" +
            gate.arrivals.get() +
            ")"
        );
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("Interrupted awaiting arrivals at RaceGate point '" + point + "'", e);
    }
  }

  /** Returns the current arrival count at {@code point}, or {@code 0} if unseen. */
  public int arrivals(String point) {
    Point gate = points.get(point);
    return gate != null ? gate.arrivals.get() : 0;
  }

  /** Releases {@code point}, unblocking current and future waiters. */
  public void release(String point) {
    point(point).latch.countDown();
  }

  /** Releases every registered point. */
  public void releaseAll() {
    for (Point gate : points.values()) {
      gate.latch.countDown();
    }
  }

  /** Asserts that {@code future} remains incomplete for at least {@code grace}. */
  public void assertBlocked(Future<?> future, Duration grace) {
    try {
      future.get(grace.toNanos(), TimeUnit.NANOSECONDS);
      throw new AssertionError("Expected task to remain blocked for " + grace + ", but it completed");
    } catch (TimeoutException expected) {
      // Task stayed blocked for the full grace window.
    } catch (ExecutionException e) {
      throw new AssertionError("Expected task to remain blocked for " + grace + ", but it failed", e.getCause());
    } catch (CancellationException e) {
      throw new AssertionError("Expected task to remain blocked for " + grace + ", but it was cancelled", e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("Interrupted while verifying task remained blocked", e);
    }
  }

  /** Marks this gate closed and releases all current and future waiters. */
  @Override
  public void close() {
    closed.set(true);
    releaseAll();
  }

  private Point point(String name) {
    Point gate = points.computeIfAbsent(name, key -> new Point());
    if (closed.get()) {
      gate.latch.countDown();
    }
    return gate;
  }

  private static final class Point {

    private final CountDownLatch latch = new CountDownLatch(1);
    private final AtomicInteger arrivals = new AtomicInteger();

    private synchronized void arrive() {
      arrivals.incrementAndGet();
      notifyAll();
    }

    private synchronized boolean awaitArrivals(int count, Duration timeout) throws InterruptedException {
      long deadline = System.nanoTime() + timeout.toNanos();
      while (arrivals.get() < count) {
        long remainingNanos = deadline - System.nanoTime();
        if (remainingNanos <= 0L) {
          return false;
        }
        wait(remainingNanos / 1_000_000L, (int) (remainingNanos % 1_000_000L));
      }
      return true;
    }
  }
}
