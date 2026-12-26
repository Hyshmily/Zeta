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

import io.github.hyshmily.zeta.util.Internal;
import java.util.Objects;

/**
 * A HOT/COOL decision emitted by the Worker's sliding-window pipeline.
 *
 * @param kind            the decision operation (never {@code null})
 * @param cacheKey        the affected cache key (never {@code null})
 * @param decisionVersion causal version allocated under the per-key lock; {@code 0} when unallocated
 */
@Internal
public record ZetaDecision(DecisionKind kind, String cacheKey, long decisionVersion) {
  public ZetaDecision {
    Objects.requireNonNull(kind, "kind must not be null");
    Objects.requireNonNull(cacheKey, "cacheKey must not be null");
  }

  /** Creates an unversioned HOT decision. */
  public static ZetaDecision hot(String cacheKey) {
    return new ZetaDecision(DecisionKind.HOT, cacheKey, 0L);
  }

  /** Creates a versioned HOT decision. */
  public static ZetaDecision hot(String cacheKey, long decisionVersion) {
    return new ZetaDecision(DecisionKind.HOT, cacheKey, decisionVersion);
  }

  /** Creates an unversioned COOL decision. */
  public static ZetaDecision cool(String cacheKey) {
    return new ZetaDecision(DecisionKind.COOL, cacheKey, 0L);
  }

  /** Creates a versioned COOL decision. */
  public static ZetaDecision cool(String cacheKey, long decisionVersion) {
    return new ZetaDecision(DecisionKind.COOL, cacheKey, decisionVersion);
  }
}
