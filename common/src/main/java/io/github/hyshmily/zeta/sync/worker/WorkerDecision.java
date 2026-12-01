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

import static io.github.hyshmily.zeta.cache.CacheKeysPolicy.logicalNamespaceOf;

import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.model.DecisionStamp;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * One Worker HOT/COOL lifecycle decision for a single cache key.
 *
 * <p>Each decision carries the originating Worker's monotonic {@link DecisionStamp}: the decision
 * version orders decisions idempotently while {@code nodeId} and {@code epoch} partition the
 * version space per Worker incarnation. This control-plane version space is orthogonal to the
 * application-level {@code dataVersion} allocated locally by the receiving node's stamp clock.
 *
 * <p>The frame it travels in is defined by
 * {@link io.github.hyshmily.zeta.transport.wire.WireCodec}, which is also the plane's validation
 * boundary: only a decision with a positive, orderable version is ever constructed.
 *
 * @param id       time-sortable message trace identifier (originating Worker wall-clock ms;
 *                 {@code 0L} when missing or non-numeric)
 * @param cacheKey the affected physical cache key; never {@code null}
 * @param stamp    the Worker decision stamp (version, node id, epoch, and {@link DecisionKind})
 */
public record WorkerDecision(long id, String cacheKey, DecisionStamp stamp) {
  /** Validates that {@code cacheKey} and {@code stamp} are non-null. */
  public WorkerDecision {
    Objects.requireNonNull(cacheKey, "cacheKey must not be null");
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
   * The logical name of the affected key's namespace, with its encoding delimiter removed:
   * {@code users} for both {@code users\u0000u-1} (TYPED) and {@code users:u-1} (PLAIN). A
   * listener can tag or partition by namespace without parsing the physical key.
   *
   * @return the namespace name, or {@code null} when the key carries none
   */
  public @Nullable String namespace() {
    return logicalNamespaceOf(cacheKey);
  }
}
