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

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * One peer cache-sync event as seen by {@link SyncPolicy} and {@link SyncListener}.
 *
 * @param key     the affected business key, the clear prefix, or {@code null} for
 *                {@link SyncType#INVALIDATE_ALL}
 * @param type    the sync operation; never {@code null}
 * @param version the positive data-version stamp of the operation
 * @param traceId time-sortable message trace identifier (wall-clock ms, or {@code 0L} when
 *                omitted); orders nothing
 */
public record SyncEvent(@Nullable String key, SyncType type, long version, long traceId) {
  /** Validates operation, positive version, and key presence rules. */
  public SyncEvent {
    Objects.requireNonNull(type, "type must not be null");
    if (version <= 0L) {
      throw new IllegalArgumentException("version must be positive, got " + version);
    }
    if (type == SyncType.INVALIDATE_ALL) {
      if (key != null) {
        throw new IllegalArgumentException("a table-wide clear must not carry a key");
      }
    } else if (key == null || key.isBlank()) {
      throw new IllegalArgumentException(type + " requires a non-blank key");
    }
  }

  /** Creates a sync event without a trace identifier ({@code traceId = 0L}). */
  public static SyncEvent of(@Nullable String key, SyncType type, long version) {
    return new SyncEvent(key, type, version, 0L);
  }

  /** Returns {@code true} for clear operations ({@code INVALIDATE_ALL}, {@code INVALIDATE_PREFIX}). */
  public boolean isClear() {
    return type.isClear();
  }

  /** Returns {@code true} for single-key operations ({@code INVALIDATE}, {@code REFRESH}). */
  public boolean isSingleKey() {
    return !type.isClear();
  }

  /** Returns {@code true} for {@link SyncType#INVALIDATE}. */
  public boolean isInvalidate() {
    return type == SyncType.INVALIDATE;
  }

  /** Returns {@code true} for {@link SyncType#REFRESH}. */
  public boolean isRefresh() {
    return type.isRefresh();
  }

  /** Returns the target prefix for {@link SyncType#INVALIDATE_PREFIX}, or {@code null} otherwise. */
  public @Nullable String prefix() {
    return type == SyncType.INVALIDATE_PREFIX ? key : null;
  }

  /** Returns {@code true} when this event may affect any key starting with {@code prefix}. */
  public boolean affectsPrefix(String prefix) {
    CacheKeysPolicy.requireValidPrefix(prefix);
    if (type == SyncType.INVALIDATE_ALL) {
      return true;
    }
    String target = Objects.requireNonNull(key, "a non-table-wide sync event carries a key");
    return type == SyncType.INVALIDATE_PREFIX
      ? target.startsWith(prefix) || prefix.startsWith(target)
      : target.startsWith(prefix);
  }

  /**
   * Strips {@code prefix} from a single-key event's business key when it matches, or returns
   * {@code null} for clear events or non-matching keys.
   */
  public @Nullable String stripPrefix(String prefix) {
    if (!isSingleKey()) {
      CacheKeysPolicy.requireValidPrefix(prefix);
      return null;
    }
    return CacheKeysPolicy.stripPrefix(prefix, Objects.requireNonNull(key, "a single-key sync event carries a key"));
  }

  /** Returns this event stamped at {@code effectiveVersion} (used for clock-drift repair). */
  @Internal
  public SyncEvent withVersion(long effectiveVersion) {
    return effectiveVersion == version ? this : new SyncEvent(key, type, effectiveVersion, traceId);
  }
}
