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

import io.github.hyshmily.zeta.sync.ConsumerProperties;
import io.github.hyshmily.zeta.util.Internal;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Configuration properties for the instance-to-instance cache synchronization
 * mechanism (INVALIDATE / REFRESH and the clear family).
 *
 * <p>Binds to the {@code zeta.sync} prefix in Spring configuration sources.
 *
 * <p>Controls the deduplication window for redundant broadcasts, the jitter window that spreads
 * peer reloads and the ordered dispatcher's budget.
 *
 * @see CacheSyncPublisher
 * @see CacheSyncListener
 */
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.sync")
@Internal
public class CacheSyncProperties extends ConsumerProperties {

  /**
   * Delay (ms) before pending sync records are flushed to the sync publisher.
   * Combines multiple writes into one batch. Deliberately small (50ms): the
   * window is the sync plane's propagation latency, so it trades merge
   * efficiency for freshness — peers see a write within ~50ms.
   */
  @PositiveOrZero
  private long flushDelayMs = 50;

  /** Time window (seconds) for deduplicating repeated broadcasts of one cache key.
   * Within this window, a send that does not outrank the recorded claim is silently
   * dropped; an equal-version INVALIDATE still replaces a REFRESH claim. */
  @Positive
  private int dedupWindowSeconds = 10;

  /** Maximum number of entries in the in-memory deduplication cache.
   * When full, Caffeine's Window TinyLFU policy evicts entries. */
  @Positive
  private int dedupMaxSize = 10_000;

  public CacheSyncProperties() {
    setJitterMs(50);
    setSchedulerPoolSize(6);
    setMaxPendingUnits(50_000);
  }
}
