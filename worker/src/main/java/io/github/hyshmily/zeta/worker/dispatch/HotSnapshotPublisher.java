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

/**
 * Pushes the Worker's live HOT set to one App session, in chunks, when its downlink opens.
 *
 * <p>A decision is broadcast once, so an instance that connects after a key became hot never hears
 * about it: a Pod added by the autoscaler, or an instance reconnecting after a network blip, runs
 * with an empty lease table while the Worker stays on the already-hot fast path for the whole lease.
 * Re-broadcasting on a timer would answer that with steady traffic proportional to the hot set; a
 * snapshot answers it once per connection, with the state as of that instant.
 *
 * <p><b>The walk belongs to the decision drain thread.</b> {@code HotKeyRegistry.promote} allocates
 * a version before it publishes the entry, and the entry's HOT is submitted after the publication.
 * Sampling here, on the same thread that sends those decisions, is what makes "every entry this walk
 * missed is above the fence" true: no HOT can be sent between two chunks of a snapshot that
 * describes it.
 *
 * <p><b>An empty set still sends one frame.</b> The receiver reconciles its leases against the
 * snapshot, so an absent frame would leave every missed COOL in place; an empty last chunk is the
 * statement "this incarnation holds nothing".
 */
@Internal
public final class HotSnapshotPublisher {

  /**
   * Encoded-entry budget per chunk. A key contributes at most {@code 3 * key.length() + 9} bytes
   * (a UTF-8 code unit is at most three bytes for one UTF-16 char, plus the length prefix and the
   * eight-byte version), so a chunk stays well inside one transport frame while still amortizing
   * the header over hundreds of ASCII keys.
   */
  private static final int CHUNK_BYTES = 48 * 1024;

  private final HotKeyRegistry registry;
  private final WorkerIdentity identity;
  private final String appName;

  /** Sequence ids are wall-clock seeded and never repeat inside one process. */
  private final AtomicLong snapshotIds = new AtomicLong(TimeSource.currentTimeMillis());

  /**
   * @param registry the authoritative HOT set
   * @param identity this process's node id and epoch, stamped on every chunk
   * @param appName  the tenant this Worker serves
   */
  public HotSnapshotPublisher(HotKeyRegistry registry, WorkerIdentity identity, String appName) {
    this.registry = registry;
    this.identity = identity;
    this.appName = appName;
  }

  /**
   * Samples the HOT set and offers its chunks to one session.
   *
   * <p>A send that no session accepted ends the sequence: the peer is gone and the remaining chunks
   * would only be encoded to be dropped.
   *
   * @param target the single session to deliver to
   */
  public void publish(FrameSender target) {
    long fenceVersion = registry.lastDecisionVersion();
    long snapshotId = snapshotIds.incrementAndGet();

    List<HotSnapshot.Entry> chunk = new ArrayList<>();
    int chunkBytes = 0;
    int chunkIndex = 0;
    for (HE entry : registry.hotEntries()) {
      String key = entry.key();
      // The wire writes UTF-8 bytes, so a non-ASCII char can cost three bytes on the wire. The
      // estimate must follow the encoded size, not the UTF-16 length, or a chunk of CJK keys can
      // exceed the transport's frame budget by almost 3x.
      int cost = key.length() * 3 + 9;
      if (!chunk.isEmpty() && chunkBytes + cost > CHUNK_BYTES) {
        if (!send(target, frame(snapshotId, fenceVersion, chunkIndex++, false, chunk))) {
          return;
        }
        chunk = new ArrayList<>();
        chunkBytes = 0;
      }
      chunk.add(new HotSnapshot.Entry(key, entry.version()));
      chunkBytes += cost;
    }
    send(target, frame(snapshotId, fenceVersion, chunkIndex, true, chunk));
  }

  /**
   * @return {@code true} when the session accepted the chunk
   */
  private static boolean send(FrameSender target, WireFrame frame) {
    return target.send(frame) > 0;
  }

  private WireFrame frame(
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
