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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link CacheSyncPublisher} covering outbound encoding, deduplication, batch chunking,
 * origin/tenant stamping, and transport refusal counting.
 */
class CacheSyncPublisherTest {

  private RecordingSyncSink sink;
  private CacheSyncProperties properties;
  private CacheSyncPublisher publisher;
  private final NodeIdentity identity = NodeIdentity.resolve("test", 1);

  @BeforeEach
  void setUp() {
    sink = new RecordingSyncSink();
    properties = new CacheSyncProperties();
    publisher = new CacheSyncPublisher(sink, properties, null, identity);
  }

  @Test
  void broadcastRefresh_shouldSendMessage() {
    publisher.broadcastRefresh("key1", 1L);
    assertThat(sink.sent()).hasSize(1);
  }

  @Test
  void broadcastInvalidate_shouldSendMessage() {
    publisher.broadcastInvalidate("key1", 1L);
    assertThat(sink.sent()).hasSize(1);
  }

  @Test
  void broadcastRefresh_shouldStampTheOriginNodeAndInstance() {
    publisher.broadcastRefresh("key1", 1L);

    WireCodec.DecodedSync decoded = RecordingSyncSink.decode(sink.only());

    assertThat(decoded.originNodeId()).isEqualTo(identity.nodeId());
    assertThat(decoded.originInstance()).isEqualTo(identity.instanceId());
  }

  @Test
  void broadcastInvalidate_shouldDeduplicate() {
    publisher.broadcastInvalidate("key1", 5L);
    publisher.broadcastInvalidate("key1", 3L);
    publisher.broadcastInvalidate("key1", 5L);
    assertThat(sink.sent()).hasSize(1);
  }

  /** A suppressed duplicate is not a failure: the caller must not count it against the buffer. */
  @Test
  void aDeduplicatedSendReturnsTrue() {
    assertThat(publisher.broadcastRefresh("key1", 1L)).isTrue();
    assertThat(publisher.broadcastRefresh("key1", 1L)).as("dedup-suppressed send").isTrue();
    assertThat(publisher.sendFailures()).isZero();
  }

  /** A transport that refuses the frame is reported to the caller and counted by the publisher. */
  @Test
  void aRefusedSendReturnsFalseAndCounts() {
    CacheSyncPublisher refusing = new CacheSyncPublisher(frame -> 0, properties, null, identity);

    assertThat(refusing.broadcastRefresh("key1", 1L)).isFalse();
    assertThat(refusing.broadcastInvalidate("key2", 1L)).isFalse();
    assertThat(refusing.sendFailures()).isEqualTo(2);
  }

  @Test
  void broadcastInvalidate_newerVersion_shouldOverrideOld() {
    publisher.broadcastInvalidate("key1", 3L);
    publisher.broadcastInvalidate("key1", 5L);
    assertThat(sink.sent()).hasSize(2);
  }

  @Test
  void staleRefreshAfterInvalidate_shouldBeSuppressedByTheSameClaim() {
    publisher.broadcastInvalidate("key1", 10L);
    publisher.broadcastRefresh("key1", 9L);

    assertThat(sink.sent()).hasSize(1);
  }

  @Test
  void newerRefreshAfterInvalidate_shouldStillSend() {
    publisher.broadcastInvalidate("key1", 10L);
    publisher.broadcastRefresh("key1", 11L);

    assertThat(sink.sent()).hasSize(2);
  }

  /** At an equal version, INVALIDATE replaces a REFRESH claim while REFRESH does not replace INVALIDATE. */
  @Test
  void equalVersionInvalidateOutranksRefreshInDedupWindow() {
    publisher.broadcastRefresh("key-1", 10L);
    publisher.broadcastInvalidate("key-1", 10L);
    publisher.broadcastRefresh("key-1", 10L);

    assertThat(sink.sent()).hasSize(2);
    WireCodec.SingleSync second = (WireCodec.SingleSync) RecordingSyncSink.decode(sink.sent().get(1));
    assertThat(second).isNotNull();
    assertThat(second.event().type()).isEqualTo(SyncType.INVALIDATE);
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
      WireCodec.BatchSync batch = (WireCodec.BatchSync) RecordingSyncSink.decode(frame);
      assertThat(batch).isNotNull();
      assertThat(batch.entries()).hasSizeLessThanOrEqualTo(SyncEntry.MAX_BATCH_ENTRIES);
      decoded += batch.entries().size();
    }
    assertThat(decoded).isEqualTo(entries.size());
  }

  @Test
  void broadcastRefresh_withAppName_shouldStampTheSender() {
    RecordingSyncSink stampedSink = new RecordingSyncSink();
    CacheSyncPublisher stamped = new CacheSyncPublisher(stampedSink, properties, "appA", identity);

    stamped.broadcastRefresh("key1", 1L);

    assertThat(senderAppOf(stampedSink.only())).isEqualTo("appA");
  }

  @Test
  void broadcastInvalidate_withAppName_shouldStampTheSender() {
    RecordingSyncSink stampedSink = new RecordingSyncSink();
    CacheSyncPublisher stamped = new CacheSyncPublisher(stampedSink, properties, "appA", identity);

    stamped.broadcastInvalidate("key1", 1L);

    assertThat(senderAppOf(stampedSink.only())).isEqualTo("appA");
  }

  @Test
  void withoutAppName_shouldOmitTheSender() {
    publisher.broadcastRefresh("key1", 1L);

    assertThat(senderAppOf(sink.only())).isNull();
  }

  /** The clear-all frame names the whole table and carries no key. */
  @Test
  void broadcastInvalidateAll_carriesTheClearStampWithoutAKey() {
    publisher.broadcastInvalidateAll(13L);

    SyncEvent message = ((WireCodec.SingleSync) RecordingSyncSink.decode(sink.only())).event();

    assertThat(message).isNotNull();
    assertThat(message.type()).isEqualTo(SyncType.INVALIDATE_ALL);
    assertThat(message.version()).isEqualTo(13L);
    assertThat(message.key()).isNull();
  }

  /** Reads the sender's tenant the way a receiver's gate does. */
  private static String senderAppOf(WireFrame frame) {
    AtomicReference<String> sender = new AtomicReference<>();
    WireCodec.decodeSync(
      frame,
      app -> {
        sender.set(app);
        return true;
      },
      ""
    );
    return sender.get();
  }
}
