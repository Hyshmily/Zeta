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
package io.github.hyshmily.zeta.sync;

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
 * Configuration properties for the Worker-decision listener ({@code zeta.decision}).
 */
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.decision")
@Internal
public class DecisionProperties {

  /** Fixed scheduler pool size for jittered decision follow-up tasks. */
  public static final int SCHEDULER_POOL_SIZE = 4;

  /** Fixed global cap (weighted units) on tasks pending in the decision dispatcher. */
  public static final int MAX_PENDING_UNITS = 200_000;

  /** Plane activation override; {@code null} follows {@code zeta.cluster.enabled}. */
  private @Nullable Boolean enabled;

  /** Maximum random start jitter before a key's first dispatcher cycle; {@code 0} disables. */
  @NotNull
  private Duration jitter = Duration.ofMillis(50);

  /** Returns the start jitter in milliseconds. */
  public long jitterMillis() {
    return jitter == null ? 0L : jitter.toMillis();
  }

  /** Validates that {@link #jitter} is not negative and fits in millisecond precision. */
  @JsonIgnore
  @AssertTrue(message = "zeta.decision.jitter must not be negative")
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
