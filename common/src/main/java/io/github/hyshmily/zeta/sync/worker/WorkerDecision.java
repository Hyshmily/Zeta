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
package io.github.hyshmily.zeta.sync.worker;

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.model.DecisionStamp;
import java.util.Objects;

/**
 * One Worker HOT/COOL lifecycle decision for a single flat business cache key.
 *
 * <p>Each decision carries the originating Worker's monotonic {@link DecisionStamp}: the decision
 * version orders decisions idempotently while {@code nodeId} and {@code epoch} partition the
 * version space per Worker incarnation. This control-plane version space is orthogonal to the
 * application-level {@code dataVersion} allocated locally by the receiving node's stamp clock.
 *
 * <p>The wire layout lives in {@link io.github.hyshmily.zeta.transport.wire.WireCodec}, which drops
 * unknown kinds, non-positive versions, negative epochs, and blank keys at decode time.
 *
 * <p><b>Example</b> inside a {@link io.github.hyshmily.zeta.heat.HotKeyListener}:
 *
 * <pre>{@code
 * @Override
 * public void onHotSkipped(WorkerDecision decision, DecisionSkipReason reason) {
 *   if (decision.inPrefix("users:")) {
 *     log.debug("Skipped {} for key={} (v={}, reason={})",
 *       decision.kind(), decision.cacheKey(), decision.stamp().decisionVersion(), reason);
 *   }
 * }
 * }</pre>
 *
 * @param id       time-sortable message trace identifier (originating Worker wall-clock ms, or
 *                 {@code 0L} when omitted)
 * @param cacheKey the affected business key; must not be {@code null} or blank
 * @param stamp    the Worker decision stamp (version, node id, epoch, and {@link DecisionKind});
 *                 must not be {@code null}
 */
public record WorkerDecision(long id, String cacheKey, DecisionStamp stamp) {
  /**
   * Validates that {@code cacheKey} is non-null/non-blank and {@code stamp} is non-null.
   *
   * @throws NullPointerException     when {@code cacheKey} or {@code stamp} is {@code null}
   * @throws IllegalArgumentException when {@code cacheKey} is blank
   */
  public WorkerDecision {
    Objects.requireNonNull(cacheKey, "cacheKey must not be null");
    if (cacheKey.isBlank()) {
      throw new IllegalArgumentException("cacheKey must not be blank");
    }
    Objects.requireNonNull(stamp, "stamp must not be null");
  }

  /** Returns the decision operation from {@link #stamp()}. */
  public DecisionKind kind() {
    return stamp.kind();
  }

  /** Returns {@code true} if this decision grants a HOT lease. */
  public boolean isHot() {
    return stamp.isHot();
  }

  /**
   * Whether the affected key sits under {@code prefix}.
   *
   * <p>The only structural test a flat key supports: reachability is {@code startsWith}, and the
   * caller owns the separator — ask with {@code users:} so a {@code users_audit} key does not match.
   * A listener can still tag or partition decisions by prefix without any decoding step.
   *
   * @param prefix the key prefix to test, non-null and non-blank
   * @return whether {@link #cacheKey()} starts with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  public boolean inPrefix(String prefix) {
    return CacheKeysPolicy.startsWith(prefix, cacheKey);
  }
}
