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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.sync.worker.HotSnapshot;
import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;

/**
 * The snapshot is a set of leases with no expiry, so it may only carry decisions the wire already
 * accepted, and every frame it writes must fit the transport's frame limit.
 */
@ZetaUnitTest
@ResourceLock(value = ZetaLocks.TIME_SOURCE, mode = ResourceAccessMode.READ)
class HotSnapshotPublisherTest {

  private static final int DEFAULT_FRAME_BYTES = 8 * 1024 * 1024;

  @Test
  void nonAsciiKeysKeepEveryChunkInsideAModestTransportFrame() {
    List<HE> entries = new ArrayList<>();
    for (int i = 0; i < 600; i++) {
      entries.add(entry("热".repeat(100) + i, i + 1L));
    }
    HotSnapshotPublisher publisher = publisher(registry(entries), acceptedEveryEntry(), DEFAULT_FRAME_BYTES);
    List<WireFrame> frames = new ArrayList<>();

    publisher.publish(recordingTarget(PrefixSubscription.WILDCARD, frames));

    assertThat(frames).as("the hot set needs several chunks").hasSizeGreaterThan(1);
    assertThat(frames).allSatisfy(frame ->
      assertThat(frame.size())
        .as("a non-ASCII chunk must stay under 64 KiB")
        .isLessThan(64 * 1024)
    );
    assertThat(keys(frames)).as("every accepted entry is published once").hasSize(600);
  }

  /**
   * A promotion whose HOT is still queued, or was refused at a full lane and aborted, never reached
   * an App. Granting it here would leave a lease no COOL will ever end: the abort sends nothing.
   */
  @Test
  void anUnconfirmedHotDoesNotEnterTheSnapshot() {
    HotKeyRegistry registry = registry(List.of(entry("k1", 100L), entry("k2", 101L)));
    WorkerBroadcaster broadcaster = mock(WorkerBroadcaster.class);
    when(broadcaster.publishedHotVersion(anyString(), anyLong(), anyLong())).thenReturn(0L);
    List<WireFrame> frames = new ArrayList<>();

    publisher(registry, broadcaster, DEFAULT_FRAME_BYTES).publish(recordingTarget(PrefixSubscription.WILDCARD, frames));

    assertThat(frames).as("an empty set still states that this incarnation holds nothing").hasSize(1);
    assertThat(entries(frames)).isEmpty();
  }

  /**
   * A re-promotion inside the debounce window is folded into the last real send, so the snapshot
   * publishes that accepted version and the decision the funnel elides changes nothing.
   */
  @Test
  void aRepromotionInsideTheDebounceWindowPublishesTheAcceptedVersion() {
    HotKeyRegistry registry = registry(List.of(entry("k", 7L)));
    WorkerBroadcaster broadcaster = mock(WorkerBroadcaster.class);
    when(broadcaster.publishedHotVersion(anyString(), anyLong(), anyLong())).thenReturn(5L);
    List<WireFrame> frames = new ArrayList<>();

    publisher(registry, broadcaster, DEFAULT_FRAME_BYTES).publish(recordingTarget(PrefixSubscription.WILDCARD, frames));

    assertThat(entries(frames))
      .singleElement()
      .satisfies(carried -> assertThat(carried.version()).isEqualTo(5L));
  }

  /**
   * The frame limit is the peer's, not a constant: a snapshot sized against our own 48 KiB budget
   * alone is refused with {@code RESOURCE_EXHAUSTED}, and the reconnect produces it again.
   */
  @Test
  void aSmallFrameLimitBoundsEveryChunkAndSkipsAnOversizeKey() {
    List<HE> entries = new ArrayList<>();
    for (int i = 0; i < 200; i++) {
      entries.add(entry("orders:item:" + i, i + 1L));
    }
    entries.add(entry("x".repeat(5_000), 999L));
    HotSnapshotPublisher publisher = publisher(registry(entries), acceptedEveryEntry(), 4 * 1024);
    List<WireFrame> frames = new ArrayList<>();

    publisher.publish(recordingTarget(PrefixSubscription.WILDCARD, frames));

    assertThat(frames).allSatisfy(frame -> assertThat(frame.size()).isLessThanOrEqualTo(4 * 1024));
    assertThat(keys(frames)).as("the key that cannot fit a single frame is skipped").hasSize(200);
    assertThat(keys(frames)).noneMatch(key -> key.length() > 1_000);
  }

  private static HotSnapshotPublisher publisher(
    HotKeyRegistry registry,
    WorkerBroadcaster broadcaster,
    int maxInboundMessageBytes
  ) {
    return new HotSnapshotPublisher(registry, broadcaster, new WorkerIdentity("worker-1", 7L), maxInboundMessageBytes);
  }

  private static FrameSender.Target recordingTarget(PrefixSubscription sub, List<WireFrame> received) {
    return recordingTarget(sub, received, 1);
  }

  private static FrameSender.Target recordingTarget(PrefixSubscription sub, List<WireFrame> received, int result) {
    return new FrameSender.Target() {
      @Override
      public PrefixSubscription subscription() {
        return sub;
      }

      @Override
      public int send(WireFrame frame) {
        if (result > 0) {
          received.add(frame);
        }
        return result;
      }
    };
  }

  @Test
  void publishAllSharesEncodedFramesAndContinuesPastRefusingTarget() {
    HotKeyRegistry registry = registry(List.of(entry("k1", 1L), entry("k2", 2L)));
    HotSnapshotPublisher publisher = publisher(registry, acceptedEveryEntry(), DEFAULT_FRAME_BYTES);
    List<WireFrame> first = new ArrayList<>();
    List<WireFrame> second = new ArrayList<>();

    publisher.publishAll(
      List.of(
        recordingTarget(PrefixSubscription.WILDCARD, first),
        recordingTarget(PrefixSubscription.WILDCARD, new ArrayList<>(), 0),
        recordingTarget(PrefixSubscription.WILDCARD, second)
      )
    );

    assertThat(first).hasSize(1);
    assertThat(second).hasSize(1);
    assertThat(second.get(0)).isSameAs(first.get(0));
    assertThat(keys(first)).containsExactly("k1", "k2");
  }

  @Test
  void publishAllGroupsBySubscriptionDeduplicatesAndShortCircuitsNone() {
    HotKeyRegistry emptyWalkRegistry = registry(List.of(entry("orders:1", 1L), entry("users:2", 2L)));
    HotSnapshotPublisher nonePublisher = publisher(emptyWalkRegistry, acceptedEveryEntry(), DEFAULT_FRAME_BYTES);
    List<WireFrame> noneFrames = new ArrayList<>();
    nonePublisher.publishAll(List.of(recordingTarget(PrefixSubscription.NONE, noneFrames)));
    assertThat(noneFrames).hasSize(1);
    assertThat(entries(noneFrames)).isEmpty();
    verify(emptyWalkRegistry, never()).hotEntries();

    HotKeyRegistry mixed = registry(List.of(entry("orders:1", 1L), entry("users:2", 2L), entry("billing:3", 3L)));
    HotSnapshotPublisher publisher = publisher(mixed, acceptedEveryEntry(), DEFAULT_FRAME_BYTES);
    List<WireFrame> ordersA = new ArrayList<>();
    List<WireFrame> ordersB = new ArrayList<>();
    List<WireFrame> wild = new ArrayList<>();
    FrameSender.Target dupOrders = recordingTarget(PrefixSubscription.of("orders:"), ordersA);

    publisher.publishAll(
      List.of(
        dupOrders,
        dupOrders,
        recordingTarget(PrefixSubscription.of("orders:"), ordersB),
        recordingTarget(PrefixSubscription.WILDCARD, wild)
      )
    );

    assertThat(keys(ordersA)).containsExactly("orders:1");
    assertThat(ordersB.get(0)).isSameAs(ordersA.get(0));
    assertThat(keys(wild)).containsExactly("orders:1", "users:2", "billing:3");
    verify(mixed).hotEntries();
  }

  @Test
  void constructorRejectsAFrameLimitThatCannotHoldTheFixedHeader() {
    HotKeyRegistry registry = registry(List.of());
    WorkerBroadcaster broadcaster = mock(WorkerBroadcaster.class);

    assertThatThrownBy(() -> publisher(registry, broadcaster, 1))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("max-frame-size")
      .hasMessageContaining("HOT snapshot header");
  }

  /** Answers with each entry's own version: the state a fully acknowledged hot set would have. */
  private static WorkerBroadcaster acceptedEveryEntry() {
    WorkerBroadcaster broadcaster = mock(WorkerBroadcaster.class);
    when(broadcaster.publishedHotVersion(anyString(), anyLong(), anyLong())).thenAnswer(call -> call.getArgument(1));
    return broadcaster;
  }

  private static HotKeyRegistry registry(List<HE> entries) {
    HotKeyRegistry registry = mock(HotKeyRegistry.class);
    when(registry.hotEntries()).thenReturn(entries);
    when(registry.lastDecisionVersion()).thenReturn(1L);
    return registry;
  }

  private static HE entry(String key, long version) {
    HE entry = mock(HE.class);
    when(entry.key()).thenReturn(key);
    when(entry.version()).thenReturn(version);
    return entry;
  }

  private static List<HotSnapshot.Entry> entries(List<WireFrame> frames) {
    List<HotSnapshot.Entry> entries = new ArrayList<>();
    for (WireFrame frame : frames) {
      HotSnapshot chunk = WireCodec.decodeHotSnapshot(frame);
      assertThat(chunk).as("every chunk this publisher writes must decode").isNotNull();
      entries.addAll(chunk.entries());
    }
    return entries;
  }

  private static List<String> keys(List<WireFrame> frames) {
    return entries(frames).stream().map(HotSnapshot.Entry::key).toList();
  }
}
