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
package io.github.hyshmily.zeta.cache;

import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * A read-only snapshot of one L1 entry, returned by {@link io.github.hyshmily.zeta.Zeta#peekEntry}
 * / {@link io.github.hyshmily.zeta.Zeta#peekEntries} and handed to {@code SyncPolicy},
 * {@code SyncHook} and {@code HotKeyContext}. The snapshot is advisory: the resident may change
 * before the caller or framework acts on it, so the guarded write path always re-checks versions
 * and tombstones inside the L1 bin lock.
 *
 * <p>{@link #value()} is the entry's own reference, not a copy. Callers and policies must treat it
 * as read-only; mutating a value in place bypasses the cache's copy-on-write discipline.
 *
 * <p>Lifetime and expiry status are queried through {@link #isLive()}, {@link #isFresh()},
 * {@link #isStale()}, {@link #hasSoftTtl()}, {@link #isPermanent()}, {@link #remainingHardMs()},
 * {@link #remainingSoftMs()}, {@link #softExpired()} and {@link #hardExpired()}.
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * EntryView view = zeta.peekEntry("users:42");
 * if (EntryView.isLive(view)) {
 *   User user = view.valueAs(User.class);
 *   long ttlLeftMs = view.remainingHardMs();
 *   if (view.isStale()) {
 *     log.debug("Serving soft-expired user {} (hard TTL remaining {}ms)", user, ttlLeftMs);
 *   }
 * }
 * }</pre>
 */
public final class EntryView {

  private final long dataVersion;
  private final long softExpireAtMs;
  private final long hardExpireAtMs;
  private final boolean softExpired;
  private final boolean hardExpired;
  private final @Nullable Object value;

  /**
   * Creates an entry snapshot from a single monotonic-clock sample.
   *
   * @param value          the cached value, or {@code null} when the entry carries none
   * @param dataVersion    the data stamp ({@code 0} = unknown)
   * @param softExpireAtMs node-local monotonic soft-expiry instant ({@link Long#MAX_VALUE} = disabled)
   * @param hardExpireAtMs node-local monotonic hard-expiry instant ({@link Long#MAX_VALUE} = permanent)
   * @param softExpired    whether the soft window had closed at snapshot time
   * @param hardExpired    whether the hard expiry had passed at snapshot time
   */
  @Internal
  public EntryView(
    @Nullable Object value,
    long dataVersion,
    long softExpireAtMs,
    long hardExpireAtMs,
    boolean softExpired,
    boolean hardExpired
  ) {
    this.value = value;
    this.dataVersion = dataVersion;
    this.softExpireAtMs = softExpireAtMs;
    this.hardExpireAtMs = hardExpireAtMs;
    this.softExpired = softExpired;
    this.hardExpired = hardExpired;
  }

  /**
   * Returns the cached value, or {@code null} when the entry carries none.
   *
   * @return the cached value
   */
  public @Nullable Object value() {
    return value;
  }

  /**
   * Returns the data stamp ({@code 0} = unknown).
   *
   * @return the entry's data version stamp
   */
  public long dataVersion() {
    return dataVersion;
  }

  /**
   * Returns whether the soft window had closed at snapshot time.
   *
   * @return {@code true} if soft-expired at snapshot time
   */
  public boolean softExpired() {
    return softExpired;
  }

  /**
   * Returns whether the hard expiry had passed at snapshot time.
   *
   * @return {@code true} if hard-expired at snapshot time
   */
  public boolean hardExpired() {
    return hardExpired;
  }

  /**
   * The cached value as {@code type}, or {@code null} when the entry carries none or carries another
   * type.
   *
   * <p>A snapshot is advisory and typeless: it cannot know the value's type, so a caller that does —
   * a policy that owns the pattern, a diagnostic that knows what it stored — asks for it here
   * instead of casting {@link #value()} and catching a {@code ClassCastException} from a field the
   * type system never saw.
   *
   * @param type the expected value type
   * @param <T>  the expected value type
   * @return the value when it is an instance of {@code type}, otherwise {@code null}
   * @throws NullPointerException when {@code type} is {@code null}
   */
  public <T> @Nullable T valueAs(Class<T> type) {
    Objects.requireNonNull(type, "type");
    return type.isInstance(value) ? type.cast(value) : null;
  }

  /**
   * Whether this entry carries a soft deadline at all.
   *
   * <p>{@link #softExpired()} answers {@code false} both for a window that is still open and for an
   * entry created with no window ({@code softTtl = -1}), so it cannot tell them apart. This is the
   * flag that does: an entry without a window is never refreshed in the background, and a policy
   * asking "can a refresh ever be armed for this entry" needs this answer, not the expiry one.
   *
   * @return whether the entry carries a soft window
   */
  public boolean hasSoftTtl() {
    return softExpireAtMs != Long.MAX_VALUE;
  }

  /**
   * Whether a snapshot represents a servable entry: present and not past its hard deadline. The
   * null-safe form of {@code view != null && !view.hardExpired()}, so a policy does not repeat the
   * pair — and cannot get it wrong by testing only one half.
   *
   * @param view the snapshot, or {@code null} for an absent key
   * @return whether the entry is servable
   */
  public static boolean isLive(@Nullable EntryView view) {
    return view != null && !view.hardExpired();
  }

  /**
   * The instance form of {@link #isLive(EntryView)}: whether this snapshot is servable. A caller
   * that holds a non-null snapshot reads the flag it already carries instead of repeating the
   * null check the snapshot's own creation proved.
   *
   * @return whether the entry is servable
   */
  public boolean isLive() {
    return !hardExpired;
  }

  /**
   * Whether the entry is servable <b>and</b> still inside its soft window: the "serve it and arm
   * nothing" state.
   *
   * <p>{@link #isLive()} alone cannot answer it — a live entry may be past its soft deadline and
   * still servable — and {@link #softExpired()} alone cannot either, because it says nothing about
   * the hard deadline. Composing the two flags is the only correct test, so this view composes them
   * once instead of leaving every caller to get the pair right.
   *
   * @return whether the entry is live and not soft-expired
   */
  public boolean isFresh() {
    return !hardExpired && !softExpired;
  }

  /**
   * Whether the entry is still servable but past its soft window: the stale-while-revalidate state,
   * where a read serves the value and a refresh is (or should be) in flight.
   *
   * @return whether the entry is live and soft-expired
   */
  public boolean isStale() {
    return !hardExpired && softExpired;
  }

  /**
   * Whether the entry was stored with a permanent hard lifetime, so nothing but an explicit
   * eviction or invalidation removes it.
   *
   * @return whether the hard window never closes
   */
  public boolean isPermanent() {
    return hardExpireAtMs == Long.MAX_VALUE;
  }

  /**
   * The remaining hard lifetime as of this call, clamped at zero.
   *
   * @return the remaining hard lifetime in milliseconds, or {@link Long#MAX_VALUE} when the hard
   *         window never closes
   */
  public long remainingHardMs() {
    return remainingMs(hardExpireAtMs);
  }

  /**
   * The remaining soft lifetime as of this call, clamped at zero.
   *
   * @return the remaining soft lifetime in milliseconds, or {@link Long#MAX_VALUE} when the soft
   *         window never closes
   */
  public long remainingSoftMs() {
    return remainingMs(softExpireAtMs);
  }

  private static long remainingMs(long expireAtMs) {
    if (expireAtMs == Long.MAX_VALUE) {
      return Long.MAX_VALUE;
    }
    long now = TimeSource.monotonicMillis();
    long remaining = expireAtMs - now;
    if (((expireAtMs ^ now) & (expireAtMs ^ remaining)) < 0L) {
      return expireAtMs > now ? Long.MAX_VALUE : 0L;
    }
    return Math.max(0L, remaining);
  }

  @Override
  public boolean equals(@Nullable Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof EntryView other)) {
      return false;
    }
    return (
      dataVersion == other.dataVersion &&
      softExpireAtMs == other.softExpireAtMs &&
      hardExpireAtMs == other.hardExpireAtMs &&
      softExpired == other.softExpired &&
      hardExpired == other.hardExpired &&
      Objects.equals(value, other.value)
    );
  }

  @Override
  public int hashCode() {
    int result = Objects.hashCode(value);
    result = 31 * result + Long.hashCode(dataVersion);
    result = 31 * result + Long.hashCode(softExpireAtMs);
    result = 31 * result + Long.hashCode(hardExpireAtMs);
    result = 31 * result + Boolean.hashCode(softExpired);
    result = 31 * result + Boolean.hashCode(hardExpired);
    return result;
  }

  @Override
  public String toString() {
    return (
      "EntryView[value=" +
      value +
      ", dataVersion=" +
      dataVersion +
      ", softExpired=" +
      softExpired +
      ", hardExpired=" +
      hardExpired +
      ", permanent=" +
      isPermanent() +
      ", hasSoftTtl=" +
      hasSoftTtl() +
      "]"
    );
  }
}
