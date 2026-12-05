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
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * One chunk of the Worker's live HOT set, pushed to a single App session when its downlink opens.
 *
 * <p>A decision is sent once and never repeated, so an App that was not connected when a key became
 * hot never learns about it: a scale-out Pod and a reconnecting instance both started their lease
 * table empty while the Worker kept taking the already-hot fast path. The snapshot closes that gap
 * without a periodic re-broadcast — it is the state at connect time, delivered once per session.
 *
 * <p><b>Chunking.</b> A HOT set is far larger than one frame, so a snapshot is a sequence of chunks
 * with the same {@code snapshotId}. Only the chunk with {@link #lastChunk()} may reconcile: the
 * receiver accumulates the keys of every chunk and, on the last one, revokes the live leases of this
 * incarnation that the snapshot did not list. A partial snapshot therefore never ends a lease.
 *
 * <p><b>Ordering.</b> The Worker samples the set and sends the chunks on the same thread that sends
 * HOT and COOL decisions, so no decision for a key can be interleaved between two chunks of the
 * snapshot that describes it. {@code fenceVersion} is read before the walk: every entry the snapshot
 * missed was inserted after that read and owns a higher version, which is what keeps a reconnecting
 * App from revoking a grant it is about to receive.
 *
 * @param snapshotId   identifies the sequence this chunk belongs to; a new value restarts assembly
 * @param workerId     the Worker whose HOT set this is
 * @param epoch        the Worker incarnation the set belongs to
 * @param fenceVersion highest decision version the snapshot speaks for
 * @param chunkIndex   zero-based position of this chunk
 * @param lastChunk    whether this chunk completes the snapshot
 * @param entries      the chunk's keys with their decision versions; empty only for an empty set
 * @param appName      the sending Worker's tenant, or {@code null} when it declares none
 */
@Internal
public record HotSnapshot(
  long snapshotId,
  String workerId,
  long epoch,
  long fenceVersion,
  int chunkIndex,
  boolean lastChunk,
  List<Entry> entries,
  @Nullable String appName
) {
  /** One hot key and the version of the HOT decision that granted its lease. */
  public record Entry(String key, long version) {
    /** @param key the physical key; must not be blank */
    public Entry {
      Objects.requireNonNull(key, "key must not be null");
      if (key.isBlank()) {
        throw new IllegalArgumentException("key must not be blank");
      }
      if (version <= 0L) {
        throw new IllegalArgumentException("version must be positive, got " + version);
      }
    }
  }

  /**
   * Normalizes the identity and rejects an impossible header, so a decoder bug cannot seed an
   * assembly that no later chunk can complete.
   *
   * @throws IllegalArgumentException when the identity is blank, the incarnation is negative, or a
   *                                  position field is negative
   */
  public HotSnapshot {
    workerId = Objects.requireNonNull(workerId, "workerId must not be null").trim();
    if (workerId.isBlank()) {
      throw new IllegalArgumentException("workerId must not be blank");
    }
    if (epoch < 0L || fenceVersion < 0L || chunkIndex < 0) {
      throw new IllegalArgumentException(
        "invalid snapshot header: epoch=" + epoch + ", fenceVersion=" + fenceVersion + ", chunkIndex=" + chunkIndex
      );
    }
    entries = List.copyOf(Objects.requireNonNull(entries, "entries must not be null"));
    appName = appName == null || appName.isBlank() ? null : appName;
  }
}
