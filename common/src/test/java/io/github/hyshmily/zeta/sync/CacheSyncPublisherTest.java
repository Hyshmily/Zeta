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

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.sync.local.CacheSyncProperties;
import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;

import io.github.hyshmily.zeta.sync.local.SyncType;
import io.github.hyshmily.zeta.transport.RecordingSyncSink;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.sync.local.SyncEvent;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link CacheSyncPublisher} covering message sending, blank-key skipping, and
 * deduplication of send refresh and invalidate messages.
 */
class CacheSyncPublisherTest {

  private RecordingSyncSink sink;
  private CacheSyncProperties properties;
  private CacheSyncPublisher publisher;
  private final NodeIdentity identity = new NodeIdentity("test", 1L);

  @BeforeEach
  void setUp() {
    sink = new RecordingSyncSink();
    properties = new CacheSyncProperties();
    publisher = new CacheSyncPublisher(sink, properties, null, identity);
  }

  /**
   * Verifies that broadcastRefresh hands a message to the sync sink.
   */
  @Test
  void broadcastRefresh_shouldSendMessage() {
    publisher.broadcastRefresh("key1", 1L);
    assertThat(sink.sent()).hasSize(1);
  }

  /**
   * Verifies that broadcastInvalidate hands a message to the sync sink.
   */
  @Test
  void broadcastInvalidate_shouldSendMessage() {
    publisher.broadcastInvalidate("key1", 1L);
    assertThat(sink.sent()).hasSize(1);
  }

  /**
   * The origin node id lets a receiver detect that a peer shares its 10-bit
   * dataVersion identity — the configuration in which equal stamps are skipped
   * in both directions and the peers never converge.
   */
  @Test
  void broadcastRefresh_shouldStampTheOriginNodeAndInstance() {
    publisher.broadcastRefresh("key1", 1L);

    WireCodec.DecodedSync decoded = RecordingSyncSink.decode(sentFrame());

    assertThat(decoded.originNodeId()).isEqualTo(identity.nodeId());
    assertThat(decoded.originInstance()).isEqualTo(identity.instanceId());
  }

  /**
   * Verifies that broadcastRefresh skips sending when the key is blank.
   */
  @Test
  void broadcastRefresh_shouldSkipForBlankKey() {
    publisher.broadcastRefresh("", 1L);
    assertThat(sink.sent()).isEmpty();
  }

  /**
   * Verifies that broadcastInvalidate deduplicates sends so only one message is sent per key regardless of call add.
   */
  @Test
  void broadcastInvalidate_shouldDeduplicate() {
    publisher.broadcastInvalidate("key1", 5L);
    publisher.broadcastInvalidate("key1", 3L);
    publisher.broadcastInvalidate("key1", 5L);
    assertThat(sink.sent()).hasSize(1);
  }

  /**
   * Verifies that broadcastRefresh with null key is skipped.
   */
  @Test
  void broadcastRefresh_withNullKey_shouldSkip() {
    publisher.broadcastRefresh(null, 1L);
    assertThat(sink.sent()).isEmpty();
  }

  /** A suppressed duplicate is not a failure: the caller must not count it against the buffer. */
  @Test
  void aDeduplicatedSendReturnsTrue() {
    assertThat(publisher.broadcastRefresh("key1", 1L)).isTrue();
    assertThat(publisher.broadcastRefresh("key1", 1L)).as("dedup-suppressed send").isTrue();
    assertThat(publisher.sendFailures()).isZero();
  }

  /** A transport failure is reported to the caller and counted by the publisher. */
  @Test
  void aBrokerFailureReturnsFalseAndCounts() {
    CacheSyncPublisher failing = new CacheSyncPublisher(
      frame -> {
        throw new RuntimeException("broker down");
      },
      properties,
      null,
      identity
    );

    assertThat(failing.broadcastRefresh("key1", 1L)).isFalse();
    assertThat(failing.broadcastInvalidate("key2", 1L)).isFalse();
    assertThat(failing.sendFailures()).isEqualTo(2);
  }

  /**
   * Verifies that a newer version is not deduplicated by an older one.
   */
  @Test
  void broadcastInvalidate_newerVersion_shouldOverrideOld() {
    publisher.broadcastInvalidate("key1", 3L);
    publisher.broadcastInvalidate("key1", 5L);
    assertThat(sink.sent()).hasSize(2);
  }

  /**
   * One key's INVALIDATE and REFRESH draw from the same dataVersion space: a slow
   * REFRESH at an older version must be suppressed once the INVALIDATE claim exists,
   * instead of shipping a cross-type stale broadcast.
   */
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

  @Test
  void equalVersionInvalidate_shouldOutrankARefreshClaim() {
    publisher.broadcastRefresh("key1", 10L);
    publisher.broadcastInvalidate("key1", 10L);

    assertThat(sink.sent()).hasSize(2);
  }

  // ── Application stamping (design decisions: sync messages pattern on the sync plane) ──

  @Test
  void broadcastRefresh_withAppName_shouldStampTheSender() {
    CacheSyncPublisher stamped = stampedPublisher("appA");

    stamped.broadcastRefresh("key1", 1L);

    assertThat(senderAppOf(stampedSink.only())).isEqualTo("appA");
  }

  @Test
  void broadcastInvalidate_withAppName_shouldStampTheSender() {
    CacheSyncPublisher stamped = stampedPublisher("appA");

    stamped.broadcastInvalidate("key1", 1L);

    assertThat(senderAppOf(stampedSink.only())).isEqualTo("appA");
  }

  @Test
  void withoutAppName_shouldOmitTheSender() {
    // The setUp publisher is built without an application name (null appName).
    publisher.broadcastRefresh("key1", 1L);

    assertThat(senderAppOf(sentFrame())).isNull();
  }

  /** Sink behind the publisher built with an application name. */
  private RecordingSyncSink stampedSink;

  private CacheSyncPublisher stampedPublisher(String appName) {
    stampedSink = new RecordingSyncSink();
    return new CacheSyncPublisher(stampedSink, properties, appName, identity);
  }

  private WireFrame sentFrame() {
    return sink.only();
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

  /** The clear-all frame names the whole table and carries no key. */
  @Test
  void broadcastInvalidateAll_carriesTheClearStampWithoutAKey() {
    publisher.broadcastInvalidateAll(13L);

    SyncEvent message = RecordingSyncSink.decode(sentFrame()).single();

    assertThat(message).isNotNull();
    assertThat(message.type()).isEqualTo(SyncType.INVALIDATE_ALL);
    assertThat(message.version()).isEqualTo(13L);
    assertThat(message.key()).isEqualTo(null);
  }
}
