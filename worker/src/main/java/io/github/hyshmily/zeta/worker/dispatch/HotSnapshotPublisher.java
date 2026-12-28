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
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.wire.ByteWriter;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import lombok.extern.slf4j.Slf4j;

/**
 * Pushes the Worker's live HOT set to one App session, in chunks, when its downlink opens.
 *
 * <p>A decision is broadcast once, so an instance that connects after a key became hot never hears
 * about it: a Pod added by the autoscaler, or an instance reconnecting after a network blip, runs
 * with an empty lease table while the Worker stays on the already-hot fast path for the whole lease.
 * Re-broadcasting on a timer would answer that with steady traffic proportional to the hot set; a
 * snapshot answers it once per connection, with the state as of that instant.
 *
 * <p><b>Only confirmed HOT decisions may enter the snapshot.</b> A lease carries no expiry, so an
 * entry whose decision is still queued — or was refused at a full lane and aborted, which broadcasts
 * no COOL because no App ever held the key — would leave a permanent ghost lease in the receiving
 * session. {@link WorkerBroadcaster#publishedHotVersion} answers with the accepted wire version, or
 * {@code 0} for an entry the wire knows nothing about.
 *
 * <p><b>The walk belongs to the decision drain thread.</b> {@code HotKeyRegistry.promote} allocates
 * a version before it publishes the entry, and the entry's HOT is submitted after the publication.
 * Sampling here, on the same thread that sends those decisions, is what makes "every entry this walk
 * missed is above the fence" true: no HOT can be sent between two chunks of a snapshot that
 * describes it.
 *
 * <p><b>Every frame fits the transport.</b> A chunk is sized in encoded bytes against both the
 * chunk budget and {@code zeta.transport.max-frame-size}; a frame over that limit is
 * refused by the peer with {@code RESOURCE_EXHAUSTED}, which resets the whole bidirectional stream
 * and reconnects into the same oversize snapshot — an endless reconnect loop that also carries every
 * heartbeat, decision and sync frame. A single key that cannot fit one frame alone is skipped and
 * logged rather than sent in a frame that cannot be read.
 *
 * <p><b>An empty set still sends one frame.</b> The receiver reconciles its leases against the
 * snapshot, so an absent frame would leave every missed COOL in place; an empty last chunk is the
 * statement "this incarnation holds nothing".
 */
@Slf4j
@Internal
public final class HotSnapshotPublisher {

  /**
   * Encoded-entry budget per chunk before the transport's own limit is applied. A chunk of ASCII
   * keys amortizes the header over hundreds of entries while staying well inside the default 8 MiB
   * frame; the effective budget is the smaller of this and what the configured frame limit leaves
   * after the header.
   */
  private static final int CHUNK_BYTES = 48 * 1024;

  /**
   * Largest snapshot frame header: tag, tenant, snapshot id, worker id, epoch, fence, chunk index,
   * last-chunk flag and entry count. Its two strings travel as a varint length plus UTF-8 bytes, and
   * each varint occupies at most five bytes.
   */
  private static final int FRAME_HEADER_BYTES = 1 + 5 + 8 + 5 + 8 + 8 + 5 + 1 + 5;

  /**
   * Per-entry overhead besides the key bytes: a five-byte length varint and the eight-byte version.
   */
  private static final int ENTRY_OVERHEAD_BYTES = 13;

  private final HotKeyRegistry registry;
  private final WorkerBroadcaster broadcaster;
  private final WorkerIdentity identity;
  private final String appName;

  /**
   * Encoded bytes one chunk may carry after the fixed header: the frame limit minus everything the
   * header always costs, and never more than {@link #CHUNK_BYTES}.
   */
  private final long chunkBudget;

  /** Sequence ids are wall-clock seeded and never repeat inside one process. */
  private final AtomicLong snapshotIds = new AtomicLong(TimeSource.currentTimeMillis());

  /**
   * @param registry                the HOT set every entry is filtered through
   * @param broadcaster             the ledger that proves a HOT reached the wire
   * @param identity                this process's node id and epoch, stamped on every chunk
   * @param appName                 the tenant this Worker serves
   * @param maxInboundMessageBytes  the largest frame either end accepts ({@code
   *                                zeta.transport.max-frame-size})
   */
  public HotSnapshotPublisher(
    HotKeyRegistry registry,
    WorkerBroadcaster broadcaster,
    WorkerIdentity identity,
    String appName,
    int maxInboundMessageBytes
  ) {
    this.registry = registry;
    this.broadcaster = broadcaster;
    this.identity = identity;
    this.appName = appName;
    long headerBytes =
      FRAME_HEADER_BYTES + (long) ByteWriter.utf8Length(appName) + ByteWriter.utf8Length(identity.nodeId());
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

  /**
   * Samples the HOT set once and offers its chunks to one session.
   *
   * <p>A send that no session accepted ends the sequence for that target.
   *
   * @param target the single session to deliver to
   */
  public void publish(FrameSender target) {
    publishAll(List.of(target));
  }

  /**
   * Samples and encodes the live HOT set once, then offers the shared chunks in order to every
   * target in {@code targets}. A refusal aborts only the refusing target and continues with the
   * rest.
   *
   * @param targets sessions awaiting a connect-time snapshot
   */
  public void publishAll(List<FrameSender> targets) {
    if (targets.isEmpty()) {
      return;
    }
    long nowMs = TimeSource.monotonicMillis();
    long fenceVersion = registry.lastDecisionVersion();
    long snapshotId = snapshotIds.incrementAndGet();
    List<WireFrame> frames = encodeChunks(nowMs, fenceVersion, snapshotId);
    int frameCount = frames.size();
    for (FrameSender target : targets) {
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

  private List<WireFrame> encodeChunks(long nowMs, long fenceVersion, long snapshotId) {
    List<WireFrame> frames = new ArrayList<>(4);
    List<HotSnapshot.Entry> chunk = null;
    long chunkBytes = 0L;
    int chunkIndex = 0;
    for (HE entry : registry.hotEntries()) {
      String key = entry.key();
      long version = broadcaster.publishedHotVersion(key, entry.version(), nowMs);
      if (version == 0L) {
        // The decision is queued or was rolled back: a lease granted here would never be cooled.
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
      if (chunk == null) {
        chunk = new ArrayList<>(64);
      } else if (chunkBytes + cost > chunkBudget) {
        frames.add(encodeChunk(snapshotId, fenceVersion, chunkIndex, false, chunk));
        chunkIndex++;
        chunk.clear();
        chunkBytes = 0L;
      }
      chunk.add(new HotSnapshot.Entry(key, version));
      chunkBytes += cost;
    }
    frames.add(encodeChunk(snapshotId, fenceVersion, chunkIndex, true, chunk == null ? List.of() : chunk));
    return frames;
  }

  private WireFrame encodeChunk(
    long snapshotId,
    long fenceVersion,
    int chunkIndex,
    boolean lastChunk,
    List<HotSnapshot.Entry> entries
  ) {
    return WireCodec.encodeHotSnapshot(
      new HotSnapshot(
        snapshotId,
        identity.nodeId(),
        identity.epoch(),
        fenceVersion,
        chunkIndex,
        lastChunk,
        entries,
        appName
      )
    );
  }
}
