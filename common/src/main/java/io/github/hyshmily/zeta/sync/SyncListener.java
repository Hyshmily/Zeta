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

import io.github.hyshmily.zeta.EntryView;
import java.util.List;

/**
 * Terminal observer SPI for inbound peer cache-sync outcomes. Expose one or more Spring
 * {@code @Bean}s (ordered by {@code @Order}) to observe sync outcomes.
 */
public interface SyncListener {
  /** Called after a peer {@link SyncType#REFRESH} wrote a reloaded value into L1. */
  default void afterRefresh(SyncEvent event, EntryView entry) {}

  /** Called after a peer {@link SyncType#REFRESH} degraded into a local invalidation. */
  default void afterRefreshDegraded(SyncEvent event, DegradeReason reason, DegradeEffect effect) {}

  /** Called after a peer {@link SyncType#INVALIDATE} was applied locally. */
  default void afterInvalidate(SyncEvent event) {}

  /** Called once per granted clear batch after its sweep completes. */
  default void afterClear(List<SyncEvent> clears, int affectedEntries) {}

  /** Called when a sync event produced no applied effect on L1. */
  default void onSkipped(SyncEvent event, SkipReason reason) {}

  /** Why a sync event produced no effect on L1. */
  enum SkipReason {
    /** Resident already carries an equal (for REFRESH) or strictly newer version. */
    VERSION_STALE,
    /** Per-key tombstone or clear watermark covers the event's version. */
    INVALIDATION_TOMBSTONE,
    /** A newer or higher-priority event in the same batch superseded this one. */
    SUPERSEDED,
    /** {@link SyncPolicy} returned {@code SKIP}. */
    POLICY_REJECTED,
    /** {@link SyncPolicy} returned {@code null} or threw. */
    POLICY_FAILED,
  }

  /** Why a peer {@link SyncType#REFRESH} degraded into a versioned local invalidation. */
  enum DegradeReason {
    NO_LOADER,
    EMPTY,
    DECLINED,
    POLICY_INVALIDATED,
    NOT_PREWARMABLE,
    SATURATED,
    BREAKER_OPEN,
    TIMEOUT,
    FAILED,
  }

  /** Local state change applied when a peer {@link SyncType#REFRESH} degrades. */
  enum DegradeEffect {
    /** Resident was removed at the event's version. */
    REMOVED,
    /** Hot resident with a soft TTL had its soft window closed instead of being deleted. */
    SOFT_EXPIRED,
  }
}
