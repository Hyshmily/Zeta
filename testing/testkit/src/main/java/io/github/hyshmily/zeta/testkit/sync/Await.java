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
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.jspecify.annotations.Nullable;

/** Bounded polling utility using {@link LockSupport#parkNanos(long)} backoff instead of {@code Thread.sleep}. */
public final class Await {

  public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(5);
  private static final long POLL_NANOS = 1_000_000L;

  private Await() {
    throw new AssertionError("No Await instances");
  }

  /** Polls {@code condition} up to {@link #DEFAULT_TIMEOUT}. */
  public static void until(BooleanSupplier condition) {
    until(condition, DEFAULT_TIMEOUT);
  }

  /** Polls {@code condition} until it returns {@code true} or {@code timeout} elapses. */
  public static void until(BooleanSupplier condition, Duration timeout) {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (!condition.getAsBoolean()) {
      parkOrFail(deadline, "Condition was not satisfied within " + timeout, null);
    }
  }

  /** Retries {@code assertion} up to {@link #DEFAULT_TIMEOUT}. */
  public static void untilAsserted(Runnable assertion) {
    untilAsserted(assertion, DEFAULT_TIMEOUT);
  }

  /** Retries {@code assertion} until it completes without throwing or {@code timeout} elapses. */
  public static void untilAsserted(Runnable assertion, Duration timeout) {
    long deadline = System.nanoTime() + timeout.toNanos();
    for (;;) {
      try {
        assertion.run();
        return;
      } catch (AssertionError | RuntimeException failure) {
        parkOrFail(deadline, "Assertion did not pass within " + timeout + ": " + summary(failure), failure);
      }
    }
  }

  private static void parkOrFail(long deadline, String message, @Nullable Throwable cause) {
    long remaining = deadline - System.nanoTime();
    if (remaining <= 0L) {
      throw cause != null ? new AssertionError(message, cause) : new AssertionError(message);
    }
    LockSupport.parkNanos(Math.min(POLL_NANOS, remaining));
    if (Thread.currentThread().isInterrupted()) {
      throw new AssertionError("Interrupted while awaiting: " + message, cause);
    }
  }

  private static String summary(Throwable failure) {
    String message = failure.getMessage();
    return message != null && !message.isBlank()
      ? failure.getClass().getSimpleName() + ": " + message
      : failure.toString();
  }
}
