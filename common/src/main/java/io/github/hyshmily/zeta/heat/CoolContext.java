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
package io.github.hyshmily.zeta.heat;

import org.jspecify.annotations.Nullable;

/**
 * The framework-guarded operations a {@link HeatPolicy} may request for one applied COOL decision,
 * plus the read-only facts that decision settled.
 *
 * <p><b>Lifecycle.</b> One instance belongs to one applied COOL and is created on the ordered
 * decision dispatcher thread; it is never reused or cached across decisions. The decision is
 * applied even when this node never held a HOT lease (it writes the version tombstone), so this
 * context reports "the cluster no longer considers the key hot" rather than "a live lease just
 * ended"; {@link #endedLease()} and {@link #endReason()} distinguish the two.
 *
 * <p><b>What it cannot do.</b> The context has no write handle: a COOL never evicts the resident
 * and never shortens a deadline. Its only operation is dropping a local renewal the key's policy no
 * longer authorizes.
 */
public non-sealed interface CoolContext extends HeatContext {
  /**
   * The live lease revoked by this COOL, or {@code null} when only a tombstone was written (a key
   * this node never held, or one already past its lease). Lets a policy tell "a live lease just
   * ended on this node" from "the cluster says cold".
   *
   * @return the ended lease, or {@code null}
   */
  @Nullable
  HeatLease endedLease();

  /**
   * Why {@link #endedLease()} stopped being hot: a Worker COOL, an incarnation death, or a bounded
   * lease-table eviction.
   *
   * @return the end reason, or {@code null} when no live lease was revoked
   */
  HeatLease.@Nullable EndReason endReason();

  /**
   * Drop this key's scheduled renewal when its keep-warm trigger no longer accepts it. A key that is
   * still locally hot, or still covered by a live cluster lease the trigger accepts, keeps its task.
   *
   * <p>The judgment is the framework's, not the caller's: it resolves the key's policy and re-probes
   * only the heat sources that policy opted into. The cancellation is one-shot — the next read,
   * write or admission that satisfies the trigger arms a fresh task — so this is not a way to
   * disable renewal for a key; that is {@code keepWarm = OFF} or the runtime warm switch. A
   * deployment without a scheduler treats the call as a no-op.
   */
  void cancelKeepWarmIfCold();
}
