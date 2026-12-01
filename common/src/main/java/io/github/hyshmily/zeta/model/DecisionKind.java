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
package io.github.hyshmily.zeta.model;

import org.jspecify.annotations.Nullable;

/**
 * The operation carried by a Worker decision and its lease stamp.
 *
 * <p>The kind is part of the lease, not of the cached data: a {@code COOL}
 * stamp can remain on an entry whose effective state is {@code NORMAL} (the
 * cool-down completed) or {@code HOT} (a local promotion overrode it while
 * the cluster was degraded). Keeping the kind with the stamp lets the read
 * path tell those cases apart without a second state field.
 *
 * <p>Every downstream decision asks the constant itself instead of re-comparing a value:
 * {@link #isControl()} marks the O(1) COOL control signal that bypasses the global payload budget,
 * and {@link #needsJitter()} marks the HOT path that may run a cluster-loader read and must be
 * spread across instances. Each constant carries its own {@link #wireCode()}, so the byte on the
 * wire is independent of the declaration order.
 */
public enum DecisionKind {
  HOT(1),
  COOL(2);

  private final byte wireCode;

  DecisionKind(int wireCode) {
    this.wireCode = (byte) wireCode;
  }

  /**
   * Returns the byte that names this operation on the wire.
   *
   * @return the wire code, unique within the enum
   */
  public byte wireCode() {
    return wireCode;
  }

  /**
   * Resolves the operation a frame's kind byte names.
   *
   * @param code the received byte
   * @return the operation, or {@code null} for a byte this version does not define
   */
  public static @Nullable DecisionKind fromWire(byte code) {
    return switch (code) {
      case 1 -> HOT;
      case 2 -> COOL;
      default -> null;
    };
  }

  /** Whether this decision is a control signal exempt from the global payload budget. */
  public boolean isControl() {
    return this == COOL;
  }

  /** Whether applying this decision may run the cluster loader and needs a start-jitter park. */
  public boolean needsJitter() {
    return this == HOT;
  }
}
