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
package io.github.hyshmily.zeta.sync;

import io.github.hyshmily.zeta.util.Internal;

/**
 * The business operation carried by a {@link SyncEvent}.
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

  /** Returns {@code true} for {@link #INVALIDATE_ALL} and {@link #INVALIDATE_PREFIX}. */
  public boolean isClear() {
    return this == INVALIDATE_ALL || this == INVALIDATE_PREFIX;
  }

  /** Returns {@code true} for {@link #REFRESH}. */
  public boolean isRefresh() {
    return this == REFRESH;
  }

  /** Tie-break rank at equal data version: {@link #INVALIDATE} outranks {@link #REFRESH}. */
  @Internal
  public int priority() {
    return this == INVALIDATE ? 1 : 0;
  }
}
