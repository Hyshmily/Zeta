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
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import lombok.Getter;
import lombok.Setter;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * App-to-Worker reporting configuration bound from the {@code zeta.report} prefix.
 *
 * <p>Queue bounds and consumer sizing are fixed internal constants derived from CPU cores.
 */
@Internal
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.report")
public class ZetaReportProperties {

  /** Fixed bounded dispatch queue capacity in batches. */
  public static final int QUEUE_CAPACITY = 1_024;

  /** Fixed queue offer timeout in milliseconds. */
  public static final long QUEUE_OFFER_TIMEOUT_MS = 100L;

  private static final int CACHED_PROCESSORS = Runtime.getRuntime().availableProcessors();

  /** Plane activation override; {@code null} follows {@link ZetaClusterProperties#isClusterDefaultActive(org.springframework.core.env.Environment)}. */
  private @Nullable Boolean enabled;

  /** Fixed interval at which the reporter flushes batched counts to the transport. */
  @NotNull
  private Duration interval = Duration.ofMillis(50);

  /** Returns the configured flush interval in milliseconds. */
  public long intervalMillis() {
    return interval != null ? interval.toMillis() : 50L;
  }

  /** Returns the fixed consumer thread count: {@code max(4, cores / 2)}. */
  public static int effectiveConsumerCount() {
    return Math.max(4, CACHED_PROCESSORS / 2);
  }

  /** Validates that the flush interval is at least one millisecond. */
  @JsonIgnore
  @AssertTrue(message = "zeta.report.interval must be >= 1ms")
  public boolean isIntervalValid() {
    if (interval == null) {
      return false;
    }
    try {
      return interval.toMillis() >= 1L;
    } catch (ArithmeticException e) {
      return false;
    }
  }
}
