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
package io.github.hyshmily.zeta.autoconfigure;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.github.hyshmily.zeta.util.Internal;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.ClassUtils;
import org.springframework.validation.annotation.Validated;

/**
 * Sliding-window circuit-breaker configuration bound from the {@code zeta.circuit-breaker} prefix.
 *
 * <p>This class is the single owner of window-bound validation and exception-class resolution
 * shared with {@link io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker}.
 */
@Internal
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.circuit-breaker")
public class ZetaCircuitBreakerProperties {

  /** Fixed number of buckets dividing the sliding window. */
  public static final int WINDOW_BUCKETS = 10;

  /** Fixed maximum concurrent probes allowed in {@code HALF_OPEN}. */
  public static final int HALF_OPEN_MAX_PROBES = 3;

  /** Fixed consecutive probe successes required to close the breaker. */
  public static final int CONSECUTIVE_SUCCESS_THRESHOLD = 3;

  /** Fixed maximum live per-pattern breaker shards. */
  public static final int MAX_SHARDS = 256;

  /** Largest window duration (ms) the 24-bit ring can index: {@code Long.MAX_VALUE / 8388607}. */
  public static final long MAX_WINDOW_MS = Long.MAX_VALUE / 8_388_607L;

  private static final Class<?>[] EMPTY_CLASSES = new Class<?>[0];

  /** Whether the circuit breaker is enabled. */
  private boolean enabled = false;

  /** Sliding window duration (must span at least {@value #WINDOW_BUCKETS} ms). */
  @NotNull
  private Duration window = Duration.ofSeconds(10);

  /** Failure rate threshold ({@code 0.0..1.0}); opens when exceeded. */
  @DecimalMin("0.0")
  @DecimalMax("1.0")
  private double failThreshold = 0.5;

  /** Minimum requests in the window before evaluating the failure rate. */
  @Min(0)
  private long minRequests = 20;

  /** Cooldown duration before admitting a half-open probe, and max idle duration in half-open. */
  @NotNull
  private Duration openDuration = Duration.ofSeconds(5);

  /** Fully qualified {@link Throwable} names ignored by failure accounting. */
  private List<String> excludeExceptions = new ArrayList<>();

  /** Fully qualified {@link Throwable} names counted exclusively when non-empty. */
  private List<String> includeExceptions = new ArrayList<>();

  /** Returns the configured sliding-window duration in milliseconds. */
  public long windowMillis() {
    return window != null ? window.toMillis() : 10_000L;
  }

  /** Returns the configured open/half-open cooldown in milliseconds. */
  public long openDurationMillis() {
    return openDuration != null ? openDuration.toMillis() : 5_000L;
  }

  /** Validates that {@code windowMs} satisfies the fixed bucket geometry and 24-bit ring bound. */
  public static void validateWindow(long windowMs) {
    if (windowMs < WINDOW_BUCKETS) {
      throw new IllegalArgumentException(
        "zeta.circuit-breaker.window (" + windowMs + "ms) must be >= " + WINDOW_BUCKETS + "ms"
      );
    }
    if (windowMs > MAX_WINDOW_MS) {
      throw new IllegalArgumentException(
        "zeta.circuit-breaker.window (" + windowMs + "ms) must not exceed " + MAX_WINDOW_MS + " ms"
      );
    }
  }

  /**
   * Resolves fully qualified class names to {@link Throwable} subtypes.
   *
   * @throws IllegalArgumentException if any entry is blank, unloadable, or not a {@link Throwable}
   */
  public static Class<?>[] resolveThrowableClasses(@Nullable List<String> names) {
    if (names == null || names.isEmpty()) {
      return EMPTY_CLASSES;
    }
    List<Class<?>> resolved = new ArrayList<>(names.size());
    for (String name : names) {
      if (name == null || name.isBlank()) {
        throw new IllegalArgumentException("Exception filter class name must not be blank");
      }
      Class<?> type;
      try {
        type = ClassUtils.forName(name.trim(), null);
      } catch (ClassNotFoundException | LinkageError e) {
        throw new IllegalArgumentException("Exception filter class not loadable: " + name, e);
      }
      if (!Throwable.class.isAssignableFrom(type)) {
        throw new IllegalArgumentException("Exception filter class is not a Throwable: " + name);
      }
      resolved.add(type);
    }
    return resolved.toArray(EMPTY_CLASSES);
  }

  /** Validates window geometry against {@link #WINDOW_BUCKETS} and {@link #MAX_WINDOW_MS}. */
  @JsonIgnore
  @AssertTrue(
    message = "zeta.circuit-breaker.window must be between " + WINDOW_BUCKETS + "ms and " + MAX_WINDOW_MS + "ms"
  )
  public boolean isWindowValid() {
    if (window == null) {
      return false;
    }
    try {
      long millis = window.toMillis();
      return millis >= WINDOW_BUCKETS && millis <= MAX_WINDOW_MS;
    } catch (ArithmeticException e) {
      return false;
    }
  }

  /** Validates that {@link #openDuration} is at least one millisecond. */
  @JsonIgnore
  @AssertTrue(message = "zeta.circuit-breaker.open-duration must be >= 1ms")
  public boolean isOpenDurationValid() {
    if (openDuration == null) {
      return false;
    }
    try {
      return openDuration.toMillis() >= 1L;
    } catch (ArithmeticException e) {
      return false;
    }
  }

  /** Validates that both exception filter lists contain loadable {@link Throwable} names. */
  @JsonIgnore
  @AssertTrue(
    message = "zeta.circuit-breaker include-exceptions and exclude-exceptions must list loadable Throwable class names"
  )
  public boolean isExceptionFiltersValid() {
    try {
      resolveThrowableClasses(excludeExceptions);
      resolveThrowableClasses(includeExceptions);
      return true;
    } catch (IllegalArgumentException invalid) {
      return false;
    }
  }
}
