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
package io.github.hyshmily.zeta.sync.local;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.github.hyshmily.zeta.util.Internal;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import lombok.Getter;
import lombok.Setter;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Configuration properties for instance-to-instance cache synchronization ({@code zeta.sync}).
 */
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.sync")
@Internal
public class CacheSyncProperties {

  /** Fixed broadcast deduplication window in milliseconds. */
  public static final long DEDUP_WINDOW_MS = 10_000L;

  /** Fixed maximum entries retained in the broadcast deduplication cache. */
  public static final int DEDUP_MAX_SIZE = 10_000;

  /** Fixed scheduler pool size for jittered sync follow-up tasks. */
  public static final int SCHEDULER_POOL_SIZE = 6;

  /** Fixed global cap (weighted units) on tasks pending in the sync dispatcher. */
  public static final int MAX_PENDING_UNITS = 50_000;

  /** Plane activation override; {@code null} follows {@code zeta.cluster.enabled}. */
  private @Nullable Boolean enabled;

  /** Delay before pending sync records are flushed as one batch. */
  @NotNull
  private Duration flushDelay = Duration.ofMillis(50);

  /** Maximum random start jitter before a key's first dispatcher cycle; {@code 0} disables. */
  @NotNull
  private Duration jitter = Duration.ofMillis(50);

  /** Returns the flush delay in milliseconds. */
  public long flushDelayMillis() {
    return flushDelay == null ? 0L : flushDelay.toMillis();
  }

  /** Returns the start jitter in milliseconds. */
  public long jitterMillis() {
    return jitter == null ? 0L : jitter.toMillis();
  }

  /** Validates that {@link #flushDelay} is not negative and fits in millisecond precision. */
  @JsonIgnore
  @AssertTrue(message = "zeta.sync.flush-delay must not be negative")
  public boolean isFlushDelayValid() {
    if (flushDelay == null || flushDelay.isNegative()) {
      return false;
    }
    try {
      return flushDelay.toMillis() >= 0L;
    } catch (ArithmeticException e) {
      return false;
    }
  }

  /** Validates that {@link #jitter} is not negative and fits in millisecond precision. */
  @JsonIgnore
  @AssertTrue(message = "zeta.sync.jitter must not be negative")
  public boolean isJitterValid() {
    if (jitter == null || jitter.isNegative()) {
      return false;
    }
    try {
      return jitter.toMillis() >= 0L;
    } catch (ArithmeticException e) {
      return false;
    }
  }
}
