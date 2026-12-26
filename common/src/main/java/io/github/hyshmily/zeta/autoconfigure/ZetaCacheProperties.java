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
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.util.Internal;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import java.time.Duration;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.validation.annotation.Validated;

/**
 * Cache-level configuration bound from the {@code zeta.cache} prefix: L1 Caffeine sizing, global
 * hard TTL default, and one-sided expiration jitter.
 *
 * <p>Tombstone capacity and retention are derived internally from {@link #maxSize} and load/refresh
 * timeouts.
 */
@Internal
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.cache")
public class ZetaCacheProperties {

  /** Built-in hard TTL for normal keys when {@code zeta.cache.hard-ttl} is blank. */
  public static final long DEFAULT_HARD_TTL_MS = 300_000L;

  private static final long MIN_TOMBSTONE_MAX_SIZE = 10_000L;
  private static final long MAX_TOMBSTONE_MAX_SIZE = 100_000L;
  private static final long MIN_TOMBSTONE_TTL_MS = 600_000L;

  /** Maximum number of entries in the L1 table. */
  @Min(1)
  private int maxSize = 100_000;

  /**
   * Global hard TTL for normal keys: Spring duration, bare milliseconds, or {@code permanent}.
   * Blank resolves to {@link #DEFAULT_HARD_TTL_MS}.
   */
  private String hardTtl = "5m";

  /** One-sided subtractive jitter ratio ({@code 0.0..1.0}) applied to TTL deadlines. */
  @DecimalMin("0.0")
  @DecimalMax("1.0")
  private double ttlJitter = 0.05;

  /** Derived tombstone cap: {@code clamp(maxSize / 10, 10_000, 100_000)}. */
  public int derivedTombstoneMaxSize() {
    return (int) Math.max(MIN_TOMBSTONE_MAX_SIZE, Math.min(MAX_TOMBSTONE_MAX_SIZE, maxSize / 10L));
  }

  /** Derived tombstone retention: {@code max(10m, 2 * max(loadTimeout, refreshTimeout))}. */
  public long derivedTombstoneTtlMs(ZetaLoadProperties load) {
    long longest = Math.max(load.timeoutMillis(), load.refreshTimeoutMillis());
    long doubled = longest > Long.MAX_VALUE / 2L ? Long.MAX_VALUE : longest * 2L;
    return Math.max(MIN_TOMBSTONE_TTL_MS, doubled);
  }

  /**
   * Resolves {@link #hardTtl} to positive milliseconds or {@link Long#MAX_VALUE} for
   * {@code permanent}.
   */
  public long resolvedHardTtlMs() {
    String raw = hardTtl;
    if (raw == null || raw.isBlank()) {
      return DEFAULT_HARD_TTL_MS;
    }
    String text = raw.trim();
    if ("permanent".equalsIgnoreCase(text)) {
      return Long.MAX_VALUE;
    }
    long millis = toMillis(text, "zeta.cache.hard-ttl");
    if (millis < 1L || millis > TtlPolicy.TTL_MAX_MS) {
      throw new IllegalArgumentException(
        "zeta.cache.hard-ttl must resolve to [1, " + TtlPolicy.TTL_MAX_MS + "] ms or 'permanent', but got: " + raw
      );
    }
    return millis;
  }

  /** Validates that {@link #hardTtl} resolves to an encodable duration or {@code permanent}. */
  @JsonIgnore
  @AssertTrue(
    message = "zeta.cache.hard-ttl must be a duration up to " +
      TtlPolicy.TTL_MAX_MS +
      " ms, a bare millisecond count, or 'permanent'"
  )
  public boolean isHardTtlEncodable() {
    try {
      resolvedHardTtlMs();
      return true;
    } catch (RuntimeException invalid) {
      return false;
    }
  }

  private static long toMillis(String text, String property) {
    try {
      Duration parsed = DurationStyle.detectAndParse(text);
      return parsed.toMillis();
    } catch (RuntimeException invalid) {
      throw new IllegalArgumentException(
        property + " is not a valid duration ('" + text + "'); use e.g. '5m', '500ms' or a bare millisecond count",
        invalid
      );
    }
  }
}
