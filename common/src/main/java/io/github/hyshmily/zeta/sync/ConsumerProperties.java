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

import io.github.hyshmily.zeta.util.Internal;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import lombok.Getter;
import lombok.Setter;

/**
 * The inbound-plane fields shared by the cache-sync and Worker-decision listeners: enablement, the
 * start jitter, the ordered dispatcher's pending budget and the scheduler pool size.
 *
 * <p>Each concrete {@code @ConfigurationProperties} class supplies its own plane-specific knobs and
 * defaults in its constructor; binding and Bean Validation walk the inherited bean properties
 * exactly as they do the subclass fields.
 */
@Getter
@Setter
@Internal
public abstract class ConsumerProperties {

  /** Whether this listener is enabled. */
  private boolean enabled = false;

  /**
   * Maximum random start-jitter (milliseconds) parked before a key's first dispatcher
   * cycle; {@code 0} disables the park.
   */
  @PositiveOrZero
  private int jitterMs;

  /**
   * Pool size of the scheduled executor that runs the jittered follow-up tasks. It must cover the
   * frames one connection can hand over concurrently, because a delayed task occupies a thread for
   * its whole delay.
   */
  @Positive
  private int schedulerPoolSize = 4;

  /** Global cap (in weighted units) on tasks pending in the per-key ordered dispatcher. */
  @Positive
  private int maxPendingUnits;
}
