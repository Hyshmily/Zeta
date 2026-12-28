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
package io.github.hyshmily.zeta.policy;

/**
 * Defines what to do when a cache entry is soft-expired (stale) but not
 * yet hard-expired.
 *
 * <p><b>When a policy applies.</b> A soft-expired entry is still servable: it has crossed its soft
 * deadline but not its hard deadline. The policy is consulted only in that state; a fresh entry is
 * served directly, and a hard-expired entry is evicted and reloaded as a miss regardless of stale
 * policy. An entry whose soft window is disabled (no soft TTL) never enters this state. The same
 * decision governs single reads ({@link io.github.hyshmily.zeta.Zeta#get}) and batch reads
 * ({@link io.github.hyshmily.zeta.Zeta#getAll}). The cache-aside request reads
 * ({@link io.github.hyshmily.zeta.Zeta#getIfPresent} / {@code getAllPresent}) are fresh-only and
 * never consult this policy.
 *
 * <ul>
 *   <li>{@link #RETURN} — serve the stale value immediately, no background
 *       refresh. Useful when the caller tolerates staleness and wants to
 *       avoid any upstream load.</li>
 *   <li>{@link #REVALIDATE} — block the caller until fresh data is loaded from
 *       the upstream and return that value instead of the stale one. The stale
 *       entry stays resident, so a suppressed load can still fall back to it.
 *       Concurrent revalidations of the same key coalesce through SingleFlight,
 *       so one source call serves every waiting caller.</li>
 *   <li>{@link #SOFT_REFRESH} — return the stale value immediately and
 *       trigger an asynchronous background refresh (default). The next
 *       caller finds the fresh value. A failed or empty refresh leaves the
 *       stale entry serving until its hard deadline; it never shortens or
 *       extends that deadline.</li>
 * </ul>
 *
 * <pre>{@code
 * // Default: stale-while-revalidate
 * zeta.get("users:42", () -> repo.find(42L));
 *
 * // Strict: block and reload instead of serving a stale balance
 * zeta.get("balances:42", () -> ledger.balance(42L), GetPolicy.defaults().revalidate());
 *
 * // Serve what is cached and never start a background refresh
 * zeta.get("banners", () -> bannerRepo.current(), GetPolicy.defaults().returnStale());
 * }</pre>
 */
public enum StalePolicy {
  /** Serve the stale value and never arm a refresh. */
  RETURN,
  /** Block the caller and reload the value instead of serving the stale one. */
  REVALIDATE,
  /** Serve the stale value and arm one asynchronous background refresh (the default). */
  SOFT_REFRESH,
}
