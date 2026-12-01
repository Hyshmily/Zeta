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

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.transport.RecordingSyncSink;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.sync.local.SyncEvent;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CacheSyncPublisherTest {

  private RecordingSyncSink sink;
  private CacheSyncPublisher publisher;

  @BeforeEach
  void setUp() {
    sink = new RecordingSyncSink();
    CacheSyncProperties properties = new CacheSyncProperties();
    publisher = new CacheSyncPublisher(sink, properties, null, new NodeIdentity("test", 1L));
  }

  @Test
  void anOversizedBatchIsChunkedInsteadOfDropped() {
    List<SyncEntry> entries = new ArrayList<>();
    for (int i = 0; i < SyncEntry.MAX_BATCH_ENTRIES * 2 + 1; i++) {
      entries.add(new SyncEntry("key-" + i, i + 1L));
    }

    publisher.broadcastInvalidateBatch(entries);

    List<WireFrame> sent = sink.sent();
    assertThat(sent).hasSize(3);
    int decoded = 0;
    for (WireFrame frame : sent) {
      WireCodec.ParsedSyncBatch batch = RecordingSyncSink.decode(frame).batch();
      assertThat(batch).isNotNull();
      assertThat(batch.entries()).hasSizeLessThanOrEqualTo(SyncEntry.MAX_BATCH_ENTRIES);
      decoded += batch.entries().size();
    }
    assertThat(decoded).isEqualTo(entries.size());
  }

  @Test
  void invalidEntriesAreDroppedAtTheWireBoundary() {
    publisher.broadcastInvalidateBatch(
      List.of(
        new SyncEntry("", 1L),
        new SyncEntry("blank-version", 0L),
        new SyncEntry("kept", 2L)
      )
    );

    assertThat(sink.sent()).hasSize(1);
    WireCodec.ParsedSyncBatch batch = RecordingSyncSink.decode(sink.only()).batch();
    assertThat(batch).isNotNull();
    assertThat(batch.entries()).extracting(SyncEvent::key).containsExactly("kept");
  }

  /** A non-positive single-key stamp must not occupy the dedup slot either. */
  @Test
  void aNonPositiveRefreshOrInvalidateIsNeitherSentNorClaimed() {
    publisher.broadcastRefresh("key-1", 0L);
    publisher.broadcastInvalidate("key-1", -1L);

    assertThat(sink.sent()).isEmpty();

    publisher.broadcastRefresh("key-1", 1L);

    assertThat(sink.sent()).hasSize(1);
  }
}
