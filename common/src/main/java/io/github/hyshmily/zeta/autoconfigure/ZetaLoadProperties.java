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
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Load-path configuration bound from the {@code zeta.load} prefix: foreground load budget,
 * background reload budget, and refresh concurrency.
 *
 * <p>SingleFlight capacity is fixed at {@link #IN_FLIGHT_MAX_SIZE} and retention is derived from
 * {@link #timeout}.
 */
@Internal
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.load")
public class ZetaLoadProperties {

  /** Fixed SingleFlight deduplication entry cap. */
  public static final int IN_FLIGHT_MAX_SIZE = 50_000;

  private static final long DEFAULT_TIMEOUT_MS = 3_000L;
  private static final long DEFAULT_REFRESH_TIMEOUT_MS = 5_000L;
  private static final long IN_FLIGHT_TTL_FLOOR_MS = 5_000L;
  private static final long IN_FLIGHT_TTL_PADDING_MS = 2_000L;

  /** Execution budget for one in-flight cache load; queue wait is not counted. */
  @NotNull
  private Duration timeout = Duration.ofSeconds(3);

  /** Execution budget for one background reload (soft-TTL refresh, keep-warm, or peer REFRESH). */
  @NotNull
  private Duration refreshTimeout = Duration.ofSeconds(5);

  /**
   * Maximum concurrent background reloads; {@code 0} derives half the effective load-pool maximum
   * (at least 1). Positive values are clamped to the load-pool maximum.
   */
  @Min(0)
  private int refreshConcurrency = 0;

  /** Returns the configured foreground load budget in milliseconds (null-safe). */
  public long timeoutMillis() {
    return timeout != null ? timeout.toMillis() : DEFAULT_TIMEOUT_MS;
  }

  /** Returns the configured background reload budget in milliseconds (null-safe). */
  public long refreshTimeoutMillis() {
    return refreshTimeout != null ? refreshTimeout.toMillis() : DEFAULT_REFRESH_TIMEOUT_MS;
  }

  /** Derived SingleFlight retention: {@code max(5s, timeout + 2s)} without {@code long} overflow. */
  public long derivedInFlightTtlMillis() {
    long budget = timeoutMillis();
    long padded = Math.min(budget, Long.MAX_VALUE - IN_FLIGHT_TTL_PADDING_MS) + IN_FLIGHT_TTL_PADDING_MS;
    return Math.max(IN_FLIGHT_TTL_FLOOR_MS, padded);
  }

  /** Returns the effective background-reload permit count clamped to {@code [1, loadMaxPoolSize]}. */
  public int effectiveRefreshConcurrency(int loadMaxPoolSize) {
    int bound = Math.max(1, loadMaxPoolSize);
    int maximum = refreshConcurrency > 0 ? refreshConcurrency : Math.max(1, bound / 2);
    return Math.min(maximum, bound);
  }

  /** Validates that both load-path durations are at least one millisecond. */
  @JsonIgnore
  @AssertTrue(message = "zeta.load.timeout and zeta.load.refresh-timeout must be >= 1ms")
  public boolean isDurationsValid() {
    if (timeout == null || refreshTimeout == null) {
      return false;
    }
    try {
      return timeout.toMillis() >= 1L && refreshTimeout.toMillis() >= 1L;
    } catch (ArithmeticException e) {
      return false;
    }
  }
}
