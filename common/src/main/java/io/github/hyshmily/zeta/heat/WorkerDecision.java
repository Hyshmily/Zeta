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

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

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
 * <p><b>Example</b> inside a {@link HeatListener}:
 *
 * <pre>{@code
 * @Override
 * public void onSkipped(WorkerDecision decision, HeatListener.SkipReason reason) {
 *   if (decision.inPrefix("users:")) {
 *     log.debug("Skipped {} for key={} (v={}, reason={})",
 *       decision.kind(), decision.key(), decision.stamp().version(), reason);
 *   }
 * }
 * }</pre>
 *
 * @param key     the affected business key; must not be {@code null} or blank
 * @param stamp   the Worker decision stamp (version, node id, epoch, and {@link DecisionKind});
 *                must not be {@code null}
 * @param traceId time-sortable message trace identifier (originating Worker wall-clock ms, or
 *                {@code 0L} when omitted); orders nothing
 */
public record WorkerDecision(String key, DecisionStamp stamp, long traceId) {
  /**
   * Validates that {@code key} is non-null/non-blank and {@code stamp} is non-null.
   *
   * @throws NullPointerException     when {@code key} or {@code stamp} is {@code null}
   * @throws IllegalArgumentException when {@code key} is blank
   */
  public WorkerDecision {
    Objects.requireNonNull(key, "key must not be null");
    if (key.isBlank()) {
      throw new IllegalArgumentException("key must not be blank");
    }
    Objects.requireNonNull(stamp, "stamp must not be null");
  }

  /**
   * Creates a decision without a trace identifier ({@code traceId = 0L}), for programmatic or
   * test construction where no wire message supplied one.
   *
   * @param key   the affected business key; must not be {@code null} or blank
   * @param stamp the Worker decision stamp; must not be {@code null}
   * @return the decision with {@code traceId = 0L}
   * @throws NullPointerException     when {@code key} or {@code stamp} is {@code null}
   * @throws IllegalArgumentException when {@code key} is blank
   */
  public static WorkerDecision of(String key, DecisionStamp stamp) {
    return new WorkerDecision(key, stamp, 0L);
  }

  /** Returns the decision operation from {@link #stamp()}. */
  public DecisionKind kind() {
    return stamp.kind();
  }

  /** Returns {@code true} if this decision grants a HOT lease. */
  public boolean isHot() {
    return stamp.isHot();
  }

  /** Returns {@code true} if this decision revokes a HOT lease. */
  public boolean isCool() {
    return stamp.isCool();
  }

  /**
   * Whether the affected key sits under {@code prefix}.
   *
   * <p>The only structural test a flat key supports: reachability is {@code startsWith}, and the
   * caller owns the separator — ask with {@code users:} so a {@code users_audit} key does not match.
   * A listener can still tag or partition decisions by prefix without any decoding step.
   *
   * @param prefix the key prefix to test, non-null and non-blank
   * @return whether {@link #key()} starts with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  public boolean inPrefix(String prefix) {
    return CacheKeysPolicy.startsWith(prefix, key);
  }

  /**
   * Strips {@code prefix} from {@link #key()} when it matches, or returns {@code null} otherwise.
   *
   * @param prefix the key prefix to strip, non-null and non-blank
   * @return the key suffix after {@code prefix}, or {@code null} when {@link #key()} does not
   *         start with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  public @Nullable String stripPrefix(String prefix) {
    return CacheKeysPolicy.stripPrefix(prefix, key);
  }
}
