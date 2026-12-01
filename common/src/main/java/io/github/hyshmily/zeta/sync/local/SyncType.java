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
package io.github.hyshmily.zeta.sync.local;

import org.jspecify.annotations.Nullable;

/**
 * The wire operation of a {@link SyncEvent}.
 *
 * <p>Every downstream decision reads a predicate instead of re-comparing a value:
 * <ul>
 *   <li>{@link #isClear()} — an O(n) table/namespace sweep, the control-plane family that shares
 *       one dispatcher channel and bypasses the global payload budget.</li>
 *   <li>{@link #isControl()} — an O(1) removal or clear that must survive a value-payload storm;
 *       it bypasses the global pending budget without leaving the per-key ordered channel.</li>
 *   <li>{@link #isValue()} — the operation carries a value path ({@link #REFRESH}), the only
 *       operation that runs a loader read.</li>
 *   <li>{@link #needsJitter()} — the operation runs a cluster-loader read and must be spread
 *       across peers.</li>
 * </ul>
 *
 * <p>Each constant carries its own {@link #wireCode()} so the byte on the wire is independent of
 * the declaration order; {@link #fromWire(byte)} is the one place that byte becomes an operation.
 */
public enum SyncType {
  INVALIDATE(1),
  REFRESH(2),
  INVALIDATE_ALL(3),
  INVALIDATE_PREFIX(4),
  INVALIDATE_BATCH(5);

  private final byte wireCode;

  SyncType(int wireCode) {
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
   * Resolves the operation a frame's type byte names.
   *
   * @param code the received byte
   * @return the operation, or {@code null} for a byte this version does not define
   */
  public static @Nullable SyncType fromWire(byte code) {
    return switch (code) {
      case 1 -> INVALIDATE;
      case 2 -> REFRESH;
      case 3 -> INVALIDATE_ALL;
      case 4 -> INVALIDATE_PREFIX;
      case 5 -> INVALIDATE_BATCH;
      default -> null;
    };
  }

  /** Whether applying the operation sweeps the cache table or a key namespace. */
  public boolean isClear() {
    return this == INVALIDATE_ALL || this == INVALIDATE_PREFIX;
  }

  /** Whether the operation is an O(1) control message exempt from the global pending budget. */
  public boolean isControl() {
    return this == INVALIDATE || isClear();
  }

  /** Whether the operation carries a value path: a peer REFRESH reload. */
  public boolean isValue() {
    return this == REFRESH;
  }

  /** Whether applying the operation may run a cluster-loader read. */
  public boolean needsJitter() {
    return this == REFRESH;
  }

  /**
   * The receive-side tie-break rank at one data version: INVALIDATE outranks REFRESH. The publisher
   * claim and the batch reducer share this order.
   *
   * @return the rank; a non-key type ranks below every key operation
   */
  public int priority() {
    return this == INVALIDATE ? 1 : 0;
  }
}
