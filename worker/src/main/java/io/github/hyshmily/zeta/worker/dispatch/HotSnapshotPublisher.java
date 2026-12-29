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
package io.github.hyshmily.zeta.worker.dispatch;

import io.github.hyshmily.zeta.sync.worker.HotSnapshot;
import io.github.hyshmily.zeta.transport.SessionTarget;
import io.github.hyshmily.zeta.transport.wire.ByteWriter;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Pushes the Worker's live HOT set to App sessions, in chunks, filtered by each session's
 * {@link PrefixSubscription}.
 *
 * <p><b>Only confirmed HOT decisions may enter the snapshot.</b> A lease carries no expiry, so an
 * entry whose decision is still queued or aborted must not appear here.
 * {@link WorkerBroadcaster#publishedHotVersion} returns the accepted wire version, or {@code 0}
 * when the wire knows nothing about the entry.
 *
 * <p><b>The walk belongs to the decision drain thread.</b> Sampling on the same thread that sends
 * decisions guarantees that every entry this walk missed sits above {@code fenceVersion}.
 *
 * <p><b>Every frame fits the transport.</b> Chunks are sized against both {@link #CHUNK_BYTES} and
 * {@code zeta.transport.max-frame-size}; an entry that cannot fit alone is skipped and logged.
 *
 * <p><b>An empty set still sends one frame.</b> The receiver reconciles its leases against the
 * snapshot, so an empty last chunk states "this incarnation holds nothing matching your scope".
 */
@Slf4j
@Internal
public final class HotSnapshotPublisher {

  /** Encoded-entry budget per chunk before applying the transport frame limit. */
  private static final int CHUNK_BYTES = 48 * 1024;

  /**
   * Largest snapshot frame header: tag, snapshot id, worker id length varint, epoch, fence, chunk
   * index, last-chunk flag, and entry count.
   */
  private static final int FRAME_HEADER_BYTES = 1 + 8 + 5 + 8 + 8 + 5 + 1 + 5;

  /** Per-entry overhead besides UTF-8 key bytes: 5-byte length varint + 8-byte version. */
  private static final int ENTRY_OVERHEAD_BYTES = 13;

  private final HotKeyRegistry registry;
  private final WorkerBroadcaster broadcaster;
  private final WorkerIdentity identity;
  private final long chunkBudget;
  private final AtomicLong snapshotIds = new AtomicLong(TimeSource.currentTimeMillis());

  /**
   * @param registry               the HOT set every entry is filtered through
   * @param broadcaster            the ledger that proves a HOT reached the wire
   * @param identity               this process's node id and epoch, stamped on every chunk
   * @param maxInboundMessageBytes largest frame either end accepts ({@code zeta.transport.max-frame-size})
   */
  public HotSnapshotPublisher(
    HotKeyRegistry registry,
    WorkerBroadcaster broadcaster,
    WorkerIdentity identity,
    int maxInboundMessageBytes
  ) {
    this.registry = registry;
    this.broadcaster = broadcaster;
    this.identity = identity;
    long headerBytes = FRAME_HEADER_BYTES + (long) ByteWriter.utf8Length(identity.nodeId());
    this.chunkBudget = Math.min(CHUNK_BYTES, maxInboundMessageBytes) - headerBytes;
    if (chunkBudget <= 0L) {
      throw new IllegalArgumentException(
        "zeta.transport.max-frame-size (" +
          maxInboundMessageBytes +
          ") does not leave room for a HOT snapshot header (" +
          headerBytes +
          " bytes)"
      );
    }
  }

  /** Samples the HOT set once and offers matching chunks to {@code target}. */
  public void publish(SessionTarget target) {
    publishAll(List.of(target));
  }

  /**
   * Samples the live HOT set at most once, groups heterogeneous targets by canonical
   * {@link PrefixSubscription}, and shares encoded chunks inside each group. Duplicate targets are
   * deduplicated; {@link PrefixSubscription#NONE} targets receive a single empty last chunk without
   * walking {@link HotKeyRegistry#hotEntries()}.
   */
  public void publishAll(List<SessionTarget> targets) {
    if (targets.isEmpty()) {
      return;
    }
    List<SessionTarget> unique = deduplicate(targets);
    long nowMs = TimeSource.monotonicMillis();
    long fenceVersion = registry.lastDecisionVersion();
    long snapshotId = snapshotIds.incrementAndGet();

    List<SessionTarget> noneTargets = null;
    List<SessionTarget> activeTargets = null;
    boolean allWildcard = true;
    for (SessionTarget target : unique) {
      PrefixSubscription sub = target.subscription();
      if (sub.isEmpty()) {
        if (noneTargets == null) {
          noneTargets = new ArrayList<>();
        }
        noneTargets.add(target);
        continue;
      }
      if (!sub.isWildcard()) {
        allWildcard = false;
      }
      if (activeTargets == null) {
        activeTargets = new ArrayList<>(unique.size());
      }
      activeTargets.add(target);
    }

    if (noneTargets != null) {
      List<WireFrame> empty = List.of(encodeChunk(snapshotId, fenceVersion, 0, true, List.of()));
      deliverAll(noneTargets, empty, snapshotId);
    }
    if (activeTargets == null) {
      return;
    }
    if (allWildcard) {
      deliverAll(activeTargets, encodeWildcardChunks(nowMs, fenceVersion, snapshotId), snapshotId);
      return;
    }

    LinkedHashMap<PrefixSubscription, GroupState> groups = new LinkedHashMap<>();
    for (SessionTarget target : activeTargets) {
      PrefixSubscription sub = target.subscription();
      groups.computeIfAbsent(sub, GroupState::new).targets.add(target);
    }
    List<GroupState> states = new ArrayList<>(groups.values());
    for (HE entry : registry.hotEntries()) {
      String key = entry.key();
      long version = broadcaster.publishedHotVersion(key, entry.version(), nowMs);
      if (version == 0L) {
        continue;
      }
      long cost = (long) ByteWriter.utf8Length(key) + ENTRY_OVERHEAD_BYTES;
      if (cost > chunkBudget) {
        log.warn(
          "Skipping a hot key of {} chars: its {} encoded bytes cannot fit the {} byte snapshot chunk budget",
          key.length(),
          cost,
          chunkBudget
        );
        continue;
      }
      HotSnapshot.Entry snapshotEntry = null;
      for (GroupState state : states) {
        if (!state.subscription.matchesKey(key)) {
          continue;
        }
        if (snapshotEntry == null) {
          snapshotEntry = new HotSnapshot.Entry(key, version);
        }
        state.append(snapshotEntry, cost, snapshotId, fenceVersion);
      }
    }
    for (GroupState state : states) {
      state.finish(snapshotId, fenceVersion);
      deliverAll(state.targets, state.frames, snapshotId);
    }
  }

  private static List<SessionTarget> deduplicate(List<SessionTarget> targets) {
    if (targets.size() == 1) {
      return targets;
    }
    Set<SessionTarget> seen = Collections.newSetFromMap(new IdentityHashMap<>(targets.size()));
    List<SessionTarget> unique = new ArrayList<>(targets.size());
    for (SessionTarget target : targets) {
      if (seen.add(target)) {
        unique.add(target);
      }
    }
    return unique;
  }

  private List<WireFrame> encodeWildcardChunks(long nowMs, long fenceVersion, long snapshotId) {
    GroupState wildcard = new GroupState(PrefixSubscription.WILDCARD);
    for (HE entry : registry.hotEntries()) {
      String key = entry.key();
      long version = broadcaster.publishedHotVersion(key, entry.version(), nowMs);
      if (version == 0L) {
        continue;
      }
      long cost = (long) ByteWriter.utf8Length(key) + ENTRY_OVERHEAD_BYTES;
      if (cost > chunkBudget) {
        log.warn(
          "Skipping a hot key of {} chars: its {} encoded bytes cannot fit the {} byte snapshot chunk budget",
          key.length(),
          cost,
          chunkBudget
        );
        continue;
      }
      wildcard.append(new HotSnapshot.Entry(key, version), cost, snapshotId, fenceVersion);
    }
    wildcard.finish(snapshotId, fenceVersion);
    return wildcard.frames;
  }

  private static void deliverAll(List<SessionTarget> targets, List<WireFrame> frames, long snapshotId) {
    int frameCount = frames.size();
    for (SessionTarget target : targets) {
      for (int i = 0; i < frameCount; i++) {
        if (target.send(frames.get(i)) > 0) {
          continue;
        }
        boolean lastChunk = i == frameCount - 1;
        log.warn(
          "Aborted HOT snapshot {} at {}chunk {}: session outbound queue refused the frame",
          snapshotId,
          lastChunk ? "final " : "",
          i
        );
        break;
      }
    }
  }

  private final class GroupState {

    private final PrefixSubscription subscription;
    private final List<WireFrame> frames = new ArrayList<>(4);
    private final List<SessionTarget> targets = new ArrayList<>();
    private @Nullable List<HotSnapshot.Entry> chunk;
    private long chunkBytes;
    private int chunkIndex;

    private GroupState(PrefixSubscription subscription) {
      this.subscription = subscription;
    }

    private void append(HotSnapshot.Entry entry, long cost, long snapshotId, long fenceVersion) {
      if (chunk == null) {
        chunk = new ArrayList<>(64);
      } else if (chunkBytes + cost > chunkBudget) {
        frames.add(encodeChunk(snapshotId, fenceVersion, chunkIndex++, false, chunk));
        chunk.clear();
        chunkBytes = 0L;
      }
      chunk.add(entry);
      chunkBytes += cost;
    }

    private void finish(long snapshotId, long fenceVersion) {
      frames.add(encodeChunk(snapshotId, fenceVersion, chunkIndex, true, chunk == null ? List.of() : chunk));
    }
  }

  private WireFrame encodeChunk(
    long snapshotId,
    long fenceVersion,
    int chunkIndex,
    boolean lastChunk,
    List<HotSnapshot.Entry> entries
  ) {
    return WireCodec.encodeHotSnapshot(
      new HotSnapshot(snapshotId, identity.nodeId(), identity.epoch(), fenceVersion, chunkIndex, lastChunk, entries)
    );
  }
}
