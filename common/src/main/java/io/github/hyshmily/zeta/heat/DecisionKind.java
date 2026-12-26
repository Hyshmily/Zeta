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

/**
 * The heat lifecycle operation carried by a Worker decision and its {@link DecisionStamp}.
 *
 * <p>The kind is part of the causal identity, not a separate field: a HOT stamp grants or renews a
 * cluster-hot lease, a COOL stamp revokes one and leaves a short tombstone so a late HOT at a lower
 * version cannot resurrect the key.
 */
public enum DecisionKind {
  /** Grants or renews a cluster-hot lease for a key. */
  HOT,

  /** Revokes a cluster-hot lease for a key. */
  COOL,
}
