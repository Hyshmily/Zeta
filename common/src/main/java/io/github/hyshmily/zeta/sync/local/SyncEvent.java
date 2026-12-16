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

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * One peer cache-sync event as seen by {@link SyncPolicy} and {@link SyncHook}.
 *
 * <p>Keys are flat business strings with no namespace envelope or encoding. The meaning of
 * {@link #key()} depends on {@link #type()}:
 * <ul>
 *   <li>{@link SyncType#INVALIDATE} / {@link SyncType#REFRESH} — the affected business key (e.g.
 *       {@code "users:42"}); {@link #prefix()} is {@code null}.</li>
 *   <li>{@link SyncType#INVALIDATE_PREFIX} — the swept prefix (e.g. {@code "users:"});
 *       {@link #prefix()} returns the same value.</li>
 *   <li>{@link SyncType#INVALIDATE_ALL} — {@code null}; {@link #prefix()} is also {@code null}.</li>
 * </ul>
 *
 * <p>When a policy or hook filters by key family, prefer {@link #affectsPrefix(String)} over
 * {@code event.key().startsWith(...)}: it handles single keys, overlapping prefix clears, and
 * table-wide clears uniformly without null checks:
 *
 * <pre>{@code
 * // True for key "users:42", prefix clears "users:" or "users" or "users:vip:", and INVALIDATE_ALL.
 * if (event.affectsPrefix("users:")) {
 *   meterRegistry.counter("users.sync.events", "type", event.type().name()).increment();
 * }
 * }</pre>
 *
 * @param id      the publishing message's trace id (wall-clock ms, or {@code 0L} when omitted);
 *                orders nothing
 * @param key     the affected business key, the clear prefix, or {@code null} for
 *                {@link SyncType#INVALIDATE_ALL}
 * @param type    the sync operation; never {@code null}
 * @param version the positive data-version stamp of the operation
 */
public record SyncEvent(long id, @Nullable String key, SyncType type, long version) {
  /**
   * Validates the event boundary invariants: {@code type} is non-null, {@code version} is strictly
   * positive, {@link SyncType#INVALIDATE_ALL} carries a {@code null} key, and every other operation
   * carries a non-blank key or prefix.
   *
   * @throws NullPointerException     when {@code type} is {@code null}
   * @throws IllegalArgumentException when {@code version <= 0}, an {@code INVALIDATE_ALL} event
   *                                  carries a key, or any other event carries a null/blank key
   */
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

  /**
   * Returns {@code true} when this event sweeps the whole table ({@link SyncType#INVALIDATE_ALL})
   * or a prefix family ({@link SyncType#INVALIDATE_PREFIX}).
   *
   * @return {@code true} for clear operations
   */
  public boolean isClear() {
    return type.isClear();
  }

  /**
   * Returns {@code true} when this event reloads a cached entry ({@link SyncType#REFRESH}).
   *
   * @return {@code true} for {@link SyncType#REFRESH}
   */
  public boolean isRefresh() {
    return type.isRefresh();
  }

  /**
   * Returns the target prefix for {@link SyncType#INVALIDATE_PREFIX}, or {@code null} for every
   * other operation (including {@link SyncType#INVALIDATE_ALL}).
   *
   * @return the cleared prefix, or {@code null}
   */
  public @Nullable String prefix() {
    return type == SyncType.INVALIDATE_PREFIX ? key : null;
  }

  /**
   * Returns {@code true} when this event can affect any key starting with {@code prefix}.
   *
   * <p>Because business keys are flat strings, containment is pure string-prefix matching:
   * <ul>
   *   <li>{@link SyncType#INVALIDATE_ALL} — always {@code true} (sweeps every key).</li>
   *   <li>{@link SyncType#INVALIDATE_PREFIX} — two-way {@code startsWith} overlap: {@code true}
   *       both when the clear narrows into {@code prefix} ({@code "users:vip:"} inside
   *       {@code "users:"}) and when the clear is wider and sweeps {@code prefix} from its start
   *       ({@code "users"} sweeps {@code "users:42"}).</li>
   *   <li>{@link SyncType#INVALIDATE} / {@link SyncType#REFRESH} — {@code key.startsWith(prefix)}.</li>
   * </ul>
   *
   * <p>Include the delimiter in {@code prefix} (e.g. {@code "users:"} rather than {@code "users"})
   * when sibling families such as {@code "users_audit:"} must not match.
   *
   * @param prefix the key prefix to test (non-null, non-blank)
   * @return {@code true} when the event may touch a key under {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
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
   * Strips {@code prefix} from {@link #key()} when this event carries a matching key or prefix, or
   * returns {@code null} for {@link SyncType#INVALIDATE_ALL} or a non-matching key.
   *
   * @param prefix the key prefix to strip (non-null, non-blank)
   * @return the suffix of {@link #key()} after {@code prefix}, or {@code null} when {@link #key()}
   *         is {@code null} or does not start with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  public @Nullable String stripPrefix(String prefix) {
    if (key == null) {
      CacheKeysPolicy.requireValidPrefix(prefix);
      return null;
    }
    return CacheKeysPolicy.stripPrefix(prefix, key);
  }

  /**
   * Returns this event stamped at {@code effectiveVersion}, used internally for clock-drift repair
   * when a peer's version exceeds the local stamp clock's forward-drift allowance.
   *
   * @param effectiveVersion the positive version actually applied
   * @return this instance when unchanged, otherwise a copy carrying {@code effectiveVersion}
   */
  SyncEvent withVersion(long effectiveVersion) {
    return effectiveVersion == version ? this : new SyncEvent(id, key, type, effectiveVersion);
  }
}
