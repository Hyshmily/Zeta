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
package io.github.hyshmily.zeta.worker.detection;

import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;

/** Submission boundary for HOT promotions and COOL decisions emitted by detection. */
public interface DecisionSink {
  /**
   * Submits one HOT promotion produced by the registry. A refused or shutdown-withdrawn enqueue
   * returns the seat before this call completes; the caller owns no rollback.
   *
   * @param promoted the promoted entry carrying the key and positive decision version
   */
  void submit(HE promoted);

  /**
   * Submits one HOT or COOL decision for delivery, taking the rollback on every path that never
   * reaches the wire.
   *
   * @param decision the HOT or COOL decision carrying the positive causal version
   */
  void submit(ZetaDecision decision);
}
