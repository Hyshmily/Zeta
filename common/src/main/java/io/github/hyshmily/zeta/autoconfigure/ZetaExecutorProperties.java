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
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Executor configuration bound from the {@code zeta.executors} prefix.
 *
 * <p>The broadcast-send pool uses fixed internal bounds ({@value #SEND_CORE_POOL_SIZE}..
 * {@value #SEND_MAX_POOL_SIZE}, queue {@value #SEND_QUEUE_CAPACITY}), pool rejection is always
 * {@code ABORT}, and scheduler sizing scales automatically with CPU cores.
 */
@Internal
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.executors")
public class ZetaExecutorProperties {

  /** Fixed core size for the broadcast-send pool. */
  public static final int SEND_CORE_POOL_SIZE = 4;

  /** Fixed maximum size for the broadcast-send pool. */
  public static final int SEND_MAX_POOL_SIZE = 16;

  /** Fixed queue capacity for the broadcast-send pool. */
  public static final int SEND_QUEUE_CAPACITY = 2_000;

  private static final int CACHED_PROCESSORS = Runtime.getRuntime().availableProcessors();

  /** Core pool size for the refresh fan-out and interruptible load pools. */
  @Min(1)
  private int corePoolSize = 8;

  /** Maximum pool size for the refresh fan-out and interruptible load pools. */
  @Min(1)
  private int maxPoolSize = 32;

  /** Queue capacity for the refresh fan-out and interruptible load pools. */
  @Min(1)
  private int queueCapacity = 2_000;

  /** Auto-computed pool size for the shared periodic scheduler: {@code clamp(cores, 2, 8)}. */
  public static int schedulerPoolSize() {
    return Math.max(2, Math.min(8, CACHED_PROCESSORS));
  }

  /** Validates that {@code max-pool-size >= core-pool-size}. */
  @JsonIgnore
  @AssertTrue(message = "zeta.executors.max-pool-size must be >= zeta.executors.core-pool-size")
  public boolean isExecutorPoolSizeValid() {
    return maxPoolSize >= corePoolSize;
  }
}
