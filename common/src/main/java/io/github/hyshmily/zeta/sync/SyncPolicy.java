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

import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Single replaceable strategy governing how this instance handles inbound peer cache-sync events.
 * Expose a Spring {@code @Bean} to replace the default pass-through policy.
 */
public interface SyncPolicy {
  /** Shared pass-through policy returned by {@link #defaults()}. */
  SyncPolicy DEFAULT = new SyncPolicy() {};

  /** Returns the shared pass-through policy (proceed on admit, apply unchanged on settle). */
  static SyncPolicy defaults() {
    return DEFAULT;
  }

  /** Decides whether the effective sync event proceeds, downgrades to local invalidation, or skips. */
  default Admission admit(Context context) {
    return Admission.PROCEED;
  }

  /** Settles the value resolved by a peer {@link SyncType#REFRESH} reload. */
  default ValueAction settle(Context context, Object resolvedValue) {
    return ValueAction.apply(resolvedValue);
  }

  /** Read-only facts handed to {@link #admit(Context)} and {@link #settle(Context, Object)}. */
  interface Context {
    /** Returns the effective sync event. */
    SyncEvent event();

    /** Shortcut for {@code event().key()}. */
    default @Nullable String key() {
      return event().key();
    }

    /** Shortcut for {@code event().affectsPrefix(prefix)}. */
    default boolean affectsPrefix(String prefix) {
      return event().affectsPrefix(prefix);
    }

    /** Shortcut for {@code event().stripPrefix(prefix)}. */
    default @Nullable String stripPrefix(String prefix) {
      return event().stripPrefix(prefix);
    }

    /** Advisory snapshot of the resident L1 entry, or {@code null} if absent or clear. */
    @Nullable
    EntryView entry();

    /** Whether a servable (non-hard-expired) entry is resident. */
    default boolean hasLiveEntry() {
      return EntryView.isLive(entry());
    }

    /** Whether this node's local TopK holds the event's key ({@code false} for clears). */
    boolean isLocalHot();

    /** Whether a live Worker heat lease holds the event's key ({@code false} for clears). */
    boolean isClusterHot();

    /** Whether the key is locally or cluster hot ({@code false} for clears). */
    default boolean isHot() {
      return isLocalHot() || isClusterHot();
    }

    /** Whether a local keep-warm renewal task is armed for the key ({@code false} for clears). */
    boolean isKeepWarmArmed();

    /** Effective policy projection, or {@code null} for {@link SyncType#INVALIDATE_ALL}. */
    @Nullable
    KeyPolicyView policy();
  }

  /** Admission verdict returned by {@link #admit(Context)}. */
  enum Admission {
    /** Continue with the normal sync pipeline for this event. */
    PROCEED,
    /** On {@code REFRESH}, skip loading and invalidate locally; treated as {@code PROCEED} for removals. */
    INVALIDATE,
    /** Leave the local entry untouched and report {@link SyncListener.SkipReason#POLICY_REJECTED}. */
    SKIP,
  }

  /** Post-load settlement action returned by {@link #settle(Context, Object)}. */
  sealed interface ValueAction permits ValueAction.Apply, ValueAction.Invalidate, ValueAction.Skip {
    /** Commit {@code value} into L1 at the event's version. */
    record Apply(Object value) implements ValueAction {
      public Apply {
        Objects.requireNonNull(value, "value must not be null");
      }
    }

    /** Discard the loaded value and invalidate locally. */
    final class Invalidate implements ValueAction {

      private Invalidate() {}

      @Override
      public String toString() {
        return "Invalidate";
      }
    }

    /** Leave the local entry untouched and report {@link SyncListener.SkipReason#POLICY_REJECTED}. */
    final class Skip implements ValueAction {

      private Skip() {}

      @Override
      public String toString() {
        return "Skip";
      }
    }

    ValueAction INVALIDATE = new Invalidate();
    ValueAction SKIP = new Skip();

    /** Creates an {@link Apply} action writing {@code value}. */
    static ValueAction apply(Object value) {
      return new Apply(value);
    }
  }
}
