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
package io.github.hyshmily.zeta.scheduler;

import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.util.Internal;

/**
 * The cache's outlet for "this entry may deserve a background renewal". The data plane reports
 * the event; the scheduler owns the policy, timing and gate.
 */
@Internal
public interface WarmScheduler {
  /**
   * Offer one entry to the renewal scheduler.
   *
   * @param cacheKey the business key
   * @param entry    the resident entry
   * @param signal   why the event was raised
   * @return whether a renewal task is armed for the key after this call; {@code false} when the
   *         key resolves to no loader, its keep-warm trigger refuses it, or the task budget is
   *         exhausted
   */
  boolean scheduleIfEligible(String cacheKey, CacheEntry entry, WarmSignal signal);

  /**
   * Whether a renewal task is currently armed for the key — a cheap state query for a handler,
   * not a policy judgment: it answers "is a cycle waiting", never "should one".
   *
   * @param cacheKey the business key
   * @return {@code true} when the key has an armed renewal task
   */
  boolean isArmed(String cacheKey);

  /**
   * Drop any scheduled renewal for the key.
   *
   * @param cacheKey the business key
   */
  void cancel(String cacheKey);

  /**
   * Drop the key's renewal when the task is bound to a data version at or below
   * {@code versionCeiling}. A task re-armed for a newer version belongs to a value the caller's
   * removal never saw, so it keeps running.
   *
   * @param cacheKey       the business key
   * @param versionCeiling the highest data version the caller's removal covers
   */
  void cancel(String cacheKey, long versionCeiling);

  /**
   * Drop the key's renewal when the key's keep-warm trigger no longer accepts any live heat
   * signal. A key that is still locally hot, or still covered by a live cluster lease the trigger
   * accepts, keeps its task.
   *
   * @param cacheKey the business key
   */
  void cancelIfCold(String cacheKey);
}
