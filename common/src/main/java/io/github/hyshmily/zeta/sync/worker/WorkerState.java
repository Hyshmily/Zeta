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

import io.github.hyshmily.zeta.util.Internal;

/**
 * Lifecycle state of a Worker incarnation, declared in strictly monotonic intra-epoch order:
 * {@code WARMING (0) < ACTIVE (1) < DRAINING (2)}.
 *
 * <p>Legal intra-epoch transitions move strictly forward ({@code WARMING -> ACTIVE},
 * {@code WARMING -> DRAINING}, {@code ACTIVE -> DRAINING}); {@code DRAINING} is terminal and
 * {@code ACTIVE} never reverts to {@code WARMING}. A restart mints a higher epoch. Wire encoding
 * uses explicit codes in {@code WireCodec}, never enum ordinals.
 */
@Internal
public enum WorkerState {
  /** Receiving dual-reported traffic to fill local windows without emitting decisions. */
  WARMING,
  /** Primary shard owner evaluating reports and broadcasting HOT/COOL decisions. */
  ACTIVE,
  /** Shutting down: excluded from new routing while preserving live leases for tail COOL delivery. */
  DRAINING;

  /** Returns whichever of {@code this} and {@code incoming} is later in intra-epoch lifecycle order. */
  public WorkerState advanceTo(WorkerState incoming) {
    return incoming.ordinal() > ordinal() ? incoming : this;
  }
}
