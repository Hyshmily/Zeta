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

/**
 * The business operation carried by a {@link SyncEvent}.
 *
 * <p>Only the four operations visible to {@link SyncPolicy} and {@link SyncHook} appear here; wire
 * framing details (such as multi-key invalidation batches, which the decoder unpacks into per-key
 * {@link #INVALIDATE} events before dispatch) remain inside
 * {@link io.github.hyshmily.zeta.transport.wire.WireCodec}.
 *
 * <p>Prefer the semantic predicates {@link #isClear()} and {@link #isRefresh()} over enumerating
 * constants when writing policies or hooks:
 *
 * <pre>{@code
 * if (event.type().isClear()) {
 *   return event.affectsPrefix("users:") ? Admission.PROCEED : Admission.SKIP;
 * }
 * if (event.type().isRefresh() && !context.isHot()) {
 *   return Admission.INVALIDATE_LOCAL;
 * }
 * }</pre>
 */
public enum SyncType {
  /** Remove one cached key locally at the event's version. */
  INVALIDATE,

  /** Reload one cached key from its configured background loader at the event's version. */
  REFRESH,

  /** Sweep every resident entry in L1 whose version is at or below the clear stamp. */
  INVALIDATE_ALL,

  /** Sweep every resident entry whose key starts with {@link SyncEvent#prefix()}. */
  INVALIDATE_PREFIX;

  /**
   * Returns {@code true} when applying this operation sweeps the table ({@link #INVALIDATE_ALL}) or
   * a key-prefix family ({@link #INVALIDATE_PREFIX}).
   *
   * @return {@code true} for clear operations
   */
  public boolean isClear() {
    return this == INVALIDATE_ALL || this == INVALIDATE_PREFIX;
  }

  /**
   * Returns {@code true} when this operation reloads a cached entry ({@link #REFRESH}).
   *
   * @return {@code true} for {@link #REFRESH}
   */
  public boolean isRefresh() {
    return this == REFRESH;
  }

  /**
   * Tie-break rank at an equal data version shared by batch reduction and outbound deduplication:
   * {@link #INVALIDATE} outranks {@link #REFRESH} so a removal cannot be overwritten by a reload
   * sharing the same stamp.
   */
  int priority() {
    return this == INVALIDATE ? 1 : 0;
  }
}
