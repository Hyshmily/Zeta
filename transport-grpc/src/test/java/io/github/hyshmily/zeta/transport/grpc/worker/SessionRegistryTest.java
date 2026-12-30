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
package io.github.hyshmily.zeta.transport.grpc.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link SessionRegistry} routing trie, linger batching, carryover, and drain coalescing. */
@ZetaUnitTest
class SessionRegistryTest {

  private static final RecordingExecutor DIRECT = RecordingExecutor.direct();

  @Test
  void stalledStreamQueuesUpToFrameBoundThenDrops() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = registry.open("app-1", observer, null, 3, 1024 * 1024, DIRECT);

    for (int i = 0; i < 3; i++) {
      assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();
    }
    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isFalse();
    assertThat(session.pending()).isEqualTo(3);
    assertThat(registry.dropped()).isZero();
  }

  @Test
  void byteBoundStopsLargeSyncPayloadsAndDrainReleasesBudget() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = registry.open("app-1", observer, null, 256, 2 * 1024, DIRECT);

    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 1024))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 1024))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 1024))).isFalse();
    assertThat(session.pendingBytes()).isEqualTo(2048);

    observer.ready = true;
    session.drain(64);

    assertThat(observer.sent)
      .singleElement()
      .satisfies(f -> assertThat(f.tag()).isEqualTo(WireFrame.TAG_BATCH));
    List<WireFrame> unpacked = unpackAll(observer.sent);
    assertThat(unpacked).hasSize(2);
    assertThat(session.pending()).isZero();
    assertThat(session.pendingBytes()).isZero();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 2048))).isTrue();
  }

  @Test
  void syncByteBudgetStaysExactUpToIntegerMaxValue() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = registry.open("app-1", observer, null, 300, Integer.MAX_VALUE, DIRECT);
    WireFrame large = frame(WireFrame.TAG_SYNC, 8 * 1024 * 1024);
    long accepted = 255L * 8L * 1024L * 1024L;

    for (int i = 0; i < 255; i++) {
      assertThat(session.offer(large)).as("queued frame %d", i).isTrue();
    }
    assertThat(session.pendingBytes())
      .isEqualTo(accepted)
      .isGreaterThan(Integer.MAX_VALUE - 8L * 1024L * 1024L);

    assertThat(session.offer(large)).isFalse();
    assertThat(session.pendingBytes()).isEqualTo(accepted);
  }

  @Test
  void readyStreamWritesDirectlyWithoutQueueing() {
    FakeObserver observer = new FakeObserver(true);
    SessionRegistry.Session session = new SessionRegistry().open("app-1", observer, null, 1, 1024, DIRECT);

    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 16))).isTrue();
    assertThat(observer.sent).hasSize(1);
    assertThat(session.pending()).isZero();
  }

  @Test
  void offerWithBacklogSchedulesDrainInsteadOfWritingOnCaller() {
    RecordingExecutor executor = RecordingExecutor.manual();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = new SessionRegistry().open("app-1", observer, null, 64, 1 << 20, executor);

    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();
    observer.ready = true;
    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();

    assertThat(observer.sent).isEmpty();
    assertThat(executor.pendingCount()).isEqualTo(1);

    executor.runAll();

    assertThat(unpackAll(observer.sent)).hasSize(2);
    assertThat(session.pending()).isZero();
  }

  @Test
  void drainCoalescesQueuedFramesYieldsAfterBudgetAndReschedules() {
    RecordingExecutor executor = RecordingExecutor.manual();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = new SessionRegistry().open("app-1", observer, null, 256, 1 << 20, executor);
    for (int i = 0; i < 40; i++) {
      session.offer(frame(WireFrame.TAG_DECISION, 8));
    }
    executor.runAll();

    observer.ready = true;
    session.drain(16);

    assertThat(observer.sent)
      .singleElement()
      .satisfies(f -> assertThat(f.tag()).isEqualTo(WireFrame.TAG_BATCH));
    assertThat(unpackAll(observer.sent)).hasSize(16);
    assertThat(session.pending()).isEqualTo(24);
    assertThat(executor.pendingCount()).isEqualTo(1);

    executor.runAll();

    assertThat(unpackAll(observer.sent)).hasSize(40);
    assertThat(session.pending()).isZero();
  }

  @Test
  void closeDuringWriteCompletesOnlyAfterDrainReleasesWriter() {
    FakeObserver observer = new FakeObserver(true);
    SessionRegistry registry = new SessionRegistry();
    SessionRegistry.Session session = registry.open("app-1", observer, null, 8, 1024, DIRECT);
    observer.onWrite = session::close;

    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();

    assertThat(observer.completedInsideWrite).isFalse();
    assertThat(observer.completed).isTrue();
    assertThat(registry.size()).isZero();
  }

  @Test
  void greetingPrecedesBroadcastAndSurvivesFullQueue() {
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    registry.open("app-1", observer, frame(WireFrame.TAG_HEARTBEAT, 4), 8, 1024, DIRECT);
    assertThat(registry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isEqualTo(1);

    observer.ready = true;
    observer.fireReady();
    assertThat(unpackAll(observer.sent))
      .extracting(WireFrame::tag)
      .containsExactly(WireFrame.TAG_HEARTBEAT, WireFrame.TAG_DECISION);

    FakeObserver tight = new FakeObserver(false);
    SessionRegistry tightRegistry = new SessionRegistry();
    tightRegistry.open("app-2", tight, frame(WireFrame.TAG_HEARTBEAT, 4), 1, 1024, DIRECT);
    assertThat(tightRegistry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isEqualTo(1);
    assertThat(tightRegistry.dropped()).isEqualTo(1);

    tight.ready = true;
    tight.fireReady();
    assertThat(tight.sent).extracting(WireFrame::tag).containsExactly(WireFrame.TAG_HEARTBEAT);
  }

  @Test
  void broadcastExcludeAndTargetForBypassBucket() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver first = new FakeObserver(true);
    FakeObserver second = new FakeObserver(true);
    SessionRegistry.Session firstSession = registry.open(
      "instance-1",
      first,
      PrefixSubscription.of("orders:"),
      null,
      8,
      1024,
      DIRECT
    );
    registry.open("instance-2", second, PrefixSubscription.of("orders:"), null, 8, 1024, DIRECT);

    assertThat(registry.broadcast(frame(WireFrame.TAG_SYNC, 8), "instance-1")).isEqualTo(1);
    assertThat(first.sent).isEmpty();
    assertThat(second.sent).hasSize(1);

    FrameSender.Target targeted = registry.targetFor(firstSession);
    assertThat(targeted.subscription()).isEqualTo(PrefixSubscription.of("orders:"));
    assertThat(targeted.send(frame(WireFrame.TAG_HOT_SNAPSHOT, 8))).isEqualTo(1);
    assertThat(first.sent).hasSize(1);
    assertThat(second.sent).hasSize(1);

    firstSession.close();
    assertThat(targeted.send(frame(WireFrame.TAG_HOT_SNAPSHOT, 8))).isZero();
    assertThat(registry.dropped()).isZero();
  }

  @Test
  void syncFloodCannotDisplaceControlAndControlDrainsFirst() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = registry.open("app-1", observer, null, 2, 2048, DIRECT);

    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 600))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 600))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 600))).isFalse();
    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 4))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_HEARTBEAT, 1))).isTrue();
    assertThat(session.pending()).isEqualTo(4);

    observer.ready = true;
    session.drain(64);
    assertThat(unpackAll(observer.sent))
      .extracting(WireFrame::tag)
      .containsExactly(WireFrame.TAG_DECISION, WireFrame.TAG_HEARTBEAT, WireFrame.TAG_SYNC, WireFrame.TAG_SYNC);
  }

  @Test
  void openIfAcceptingRunsGreetingOnlyWhenAdmittedAndSuppressesCloseOnRefusal() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(true);
    int[] greeted = { 0 };

    SessionRegistry.Session refused = registry.openIfAccepting(
      "app-1",
      observer,
      PrefixSubscription.WILDCARD,
      () -> {
        greeted[0]++;
        return frame(WireFrame.TAG_HEARTBEAT, 4);
      },
      8,
      1024,
      DIRECT,
      () -> false
    );

    assertThat(refused).isNull();
    assertThat(greeted[0]).isZero();
    assertThat(observer.completed).isFalse();
    assertThat(registry.size()).isZero();
    assertThat(registry.opened()).isZero();
  }

  @Test
  void radixRoutingMatchesExactKeysMidEdgeOverlapWildcardsAndMoreThan64Buckets() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver v1 = new FakeObserver(true);
    FakeObserver v2 = new FakeObserver(true);
    FakeObserver mixed = new FakeObserver(true);
    FakeObserver wild = new FakeObserver(true);
    FakeObserver other = new FakeObserver(true);
    registry.open("v1", v1, PrefixSubscription.of("orders:v1:"), null, 16, 4096, DIRECT);
    registry.open("v2", v2, PrefixSubscription.of("orders:v2:"), null, 16, 4096, DIRECT);
    registry.open("mixed", mixed, PrefixSubscription.of("orders:a:", "orders:b:"), null, 16, 4096, DIRECT);
    registry.open("wild", wild, PrefixSubscription.WILDCARD, null, 16, 4096, DIRECT);
    registry.open("other", other, PrefixSubscription.of("users:"), null, 16, 4096, DIRECT);

    assertThat(registry.hasSubscriberFor("orders:v1:42")).isTrue();
    assertThat(registry.sendKey("orders:v1:42", frame(WireFrame.TAG_DECISION, 8))).isEqualTo(2);
    assertThat(v1.sent).hasSize(1);
    assertThat(wild.sent).hasSize(1);
    assertThat(v2.sent).isEmpty();
    assertThat(other.sent).isEmpty();

    // Mid-edge prefix "orders:" must hit v1, v2, mixed (deduplicated once!), and wild, never other.
    WireFrame sweep = frame(WireFrame.TAG_SYNC, 10);
    assertThat(registry.sendPrefix("orders:", sweep, null)).isEqualTo(4);
    assertThat(v1.sent).hasSize(2);
    assertThat(v2.sent).hasSize(1);
    assertThat(mixed.sent).hasSize(1);
    assertThat(wild.sent).hasSize(2);
    assertThat(other.sent).isEmpty();

    // Exercise the > 64-bucket wide bitset deduplication path.
    SessionRegistry wide = new SessionRegistry();
    List<FakeObserver> obs = new ArrayList<>();
    for (int i = 0; i < 70; i++) {
      FakeObserver o = new FakeObserver(true);
      obs.add(o);
      wide.open("s-" + i, o, PrefixSubscription.of("p:sub" + i + ":a:", "p:sub" + i + ":b:"), null, 16, 4096, DIRECT);
    }
    assertThat(wide.sendPrefix("p:", sweep, null)).isEqualTo(70);
    assertThat(obs).allSatisfy(o -> assertThat(o.sent).hasSize(1));
    assertThat(wide.subscriptionStats()).isEqualTo(new SessionRegistry.SubscriptionStats(70, 0, 70));
  }

  @Test
  void lingerHoldsNonImmediateFramesUntilTimerHeartbeatBypassOrDrainPending() {
    ManualScheduledExecutor linger = new ManualScheduledExecutor();
    RecordingExecutor fanout = RecordingExecutor.manual();
    SessionRegistry registry = new SessionRegistry(2, 64 * 1024, 5L, fanout, linger);
    FakeObserver obs = new FakeObserver(true);
    registry.open("app-1", obs, PrefixSubscription.of("orders:"), null, 64, 1 << 20, DIRECT);

    WireFrame d1 = frame(WireFrame.TAG_DECISION, 8);
    WireFrame d2 = frame(WireFrame.TAG_DECISION, 8);
    assertThat(registry.sendKey("orders:1", d1)).isEqualTo(1);
    assertThat(registry.sendKey("orders:2", d2)).isEqualTo(1);
    assertThat(linger.pendingCount()).isEqualTo(1);
    assertThat(fanout.pendingCount()).isZero();
    assertThat(obs.sent).isEmpty();

    linger.runNext();
    fanout.runAll();
    assertThat(obs.sent)
      .singleElement()
      .satisfies(f -> assertThat(f.tag()).isEqualTo(WireFrame.TAG_BATCH));
    assertThat(unpackAll(obs.sent)).containsExactly(d1, d2);

    // Heartbeat bypasses linger and flushes immediately.
    WireFrame d3 = frame(WireFrame.TAG_DECISION, 8);
    WireFrame hb = frame(WireFrame.TAG_HEARTBEAT, 4);
    registry.sendKey("orders:3", d3);
    assertThat(linger.pendingCount()).isEqualTo(1);
    registry.sendAll(hb, null);
    fanout.runAll();
    assertThat(unpackAll(obs.sent)).containsExactly(d1, d2, d3, hb);

    // drainPending expedites a lingering bucket without waiting for the timer.
    WireFrame d4 = frame(WireFrame.TAG_DECISION, 8);
    registry.sendKey("orders:4", d4);
    assertThat(obs.sent).hasSize(2);
    registry.drainPending(500L);
    fanout.runAll();
    assertThat(unpackAll(obs.sent)).containsExactly(d1, d2, d3, hb, d4);
  }

  @Test
  void moveSessionPreservesFifoCarryoverEvictsEmptyBucketAndUpdatesStats() {
    ManualScheduledExecutor linger = new ManualScheduledExecutor();
    RecordingExecutor fanout = RecordingExecutor.manual();
    SessionRegistry registry = new SessionRegistry(2, 64 * 1024, 5L, fanout, linger);
    FakeObserver obs = new FakeObserver(true);
    SessionRegistry.Session session = registry.open(
      "app-1",
      obs,
      PrefixSubscription.of("orders:"),
      null,
      64,
      1 << 20,
      DIRECT
    );
    FrameSender.Target target = registry.targetFor(session);

    WireFrame pre = WireCodec.encodeSync("peer", 1L, SyncType.INVALIDATE, 1L, 1L, "orders:1");
    WireFrame selfEcho = WireCodec.encodeSync("app-1", 1L, SyncType.INVALIDATE, 2L, 2L, "orders:2");
    WireFrame snap = frame(WireFrame.TAG_HOT_SNAPSHOT, 8);
    assertThat(registry.sendKey("orders:1", pre, "peer")).isEqualTo(1);
    assertThat(registry.sendKey("orders:2", selfEcho, "app-1")).isZero();
    assertThat(target.send(snap)).isEqualTo(1);

    assertThat(registry.subscriptionStats()).isEqualTo(new SessionRegistry.SubscriptionStats(1, 0, 1));
    assertThat(registry.updateSubscription("app-1", PrefixSubscription.of("pay:"), true)).isNotNull();
    assertThat(registry.subscriptionStats()).isEqualTo(new SessionRegistry.SubscriptionStats(1, 0, 1));
    assertThat(target.subscription()).isEqualTo(PrefixSubscription.of("orders:", "pay:"));
    assertThat(registry.updateSubscription("app-1", PrefixSubscription.of("pay:"), true)).isNull();

    WireFrame post = WireCodec.encodeSync("peer", 1L, SyncType.INVALIDATE, 3L, 3L, "pay:9");
    assertThat(registry.sendKey("pay:9", post, "peer")).isEqualTo(1);

    registry.drainPending(500L);
    fanout.runAll();
    assertThat(unpackAll(obs.sent)).containsExactly(snap, pre, post);
    registry.closeAll();
    assertThat(registry.subscriptionStats()).isEqualTo(new SessionRegistry.SubscriptionStats(0, 0, 0));
  }

  @Test
  void shardedFanoutBundlesControlAndSyncSeparatelyAndHandlesMixedExcludes() {
    RecordingExecutor fanout = RecordingExecutor.manual();
    SessionRegistry registry = new SessionRegistry(1, 64 * 1024, 0L, fanout, null);
    FakeObserver obs1 = new FakeObserver(false);
    FakeObserver obs2 = new FakeObserver(false);
    SessionRegistry.Session s1 = registry.open("app-1", obs1, null, 8, 1024, DIRECT);
    registry.open("app-2", obs2, null, 8, 1024, DIRECT);

    WireFrame sync1 = WireCodec.encodeSync("app-1", 1L, SyncType.INVALIDATE, 1L, 1L, "k1");
    WireFrame sync2 = WireCodec.encodeSync("app-1", 1L, SyncType.INVALIDATE, 2L, 2L, "k2");
    WireFrame dec1 = frame(WireFrame.TAG_DECISION, 8);
    WireFrame dec2 = frame(WireFrame.TAG_DECISION, 8);

    assertThat(registry.broadcast(sync1, "app-1")).isEqualTo(1);
    assertThat(registry.broadcast(sync2, "app-1")).isEqualTo(1);
    assertThat(registry.broadcast(dec1)).isEqualTo(2);
    assertThat(registry.broadcast(dec2)).isEqualTo(2);
    fanout.runAll();

    assertThat(s1.pending()).isEqualTo(1);
    assertThat(s1.pendingBytes()).isZero();
    obs1.ready = true;
    s1.drain(64);
    assertThat(obs1.sent)
      .singleElement()
      .satisfies(f -> assertThat(f.tag()).isEqualTo(WireFrame.TAG_BATCH));

    RecordingExecutor fanoutSmall = RecordingExecutor.manual();
    SessionRegistry small = new SessionRegistry(1, 64 * 1024, 0L, fanoutSmall, null);
    FakeObserver a0 = new FakeObserver(true);
    FakeObserver a1 = new FakeObserver(true);
    small.open("a-0", a0, null, 8, 1024, DIRECT);
    small.open("a-1", a1, null, 8, 1024, DIRECT);
    WireFrame sa0 = WireCodec.encodeSync("a-0", 1L, SyncType.INVALIDATE, 1L, 1L, "k1");
    WireFrame sa1 = WireCodec.encodeSync("a-1", 2L, SyncType.INVALIDATE, 2L, 2L, "k2");
    assertThat(small.broadcast(sa0, "a-0")).isEqualTo(1);
    assertThat(small.broadcast(sa1, "a-1")).isEqualTo(1);
    fanoutSmall.runAll();
    assertThat(a0.sent).containsExactly(sa1);
    assertThat(a1.sent).containsExactly(sa0);

    RecordingExecutor fanoutLarge = RecordingExecutor.manual();
    SessionRegistry large = new SessionRegistry(1, 64 * 1024, 0L, fanoutLarge, null);
    List<FakeObserver> observers = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      FakeObserver obs = new FakeObserver(true);
      observers.add(obs);
      large.open("a-" + i, obs, null, 8, 1024, DIRECT);
    }
    assertThat(large.broadcast(sa0, "a-0")).isEqualTo(5);
    assertThat(large.broadcast(sa1, "a-1")).isEqualTo(5);
    fanoutLarge.runAll();
    assertThat(observers).allSatisfy(obs ->
      assertThat(obs.sent)
        .singleElement()
        .satisfies(f -> assertThat(f.tag()).isEqualTo(WireFrame.TAG_BATCH))
    );
  }

  @Test
  void bucketRecoversDrainingStateAfterUncaughtObserverThrow() {
    RecordingExecutor fanout = RecordingExecutor.manual();
    SessionRegistry registry = new SessionRegistry(1, 64 * 1024, 0L, fanout, null);
    FakeObserver observer = new FakeObserver(true);
    registry.open("app-1", observer, null, 8, 1024, DIRECT);

    observer.throwReady = true;
    WireFrame first = WireCodec.encodeFrameBatch(new WireFrame[] { frame(WireFrame.TAG_DECISION, 8) }, 1);
    WireFrame second = WireCodec.encodeFrameBatch(new WireFrame[] { frame(WireFrame.TAG_DECISION, 8) }, 1);
    WireFrame third = frame(WireFrame.TAG_DECISION, 8);
    assertThat(registry.broadcast(first)).isEqualTo(1);
    assertThat(registry.broadcast(second)).isEqualTo(1);
    assertThatThrownBy(fanout::runAll).isInstanceOf(IllegalStateException.class);

    observer.throwReady = false;
    assertThat(registry.broadcast(third)).isEqualTo(1);
    fanout.runAll();
    assertThat(observer.sent).containsExactly(second, third);
    registry.drainPending(500);
  }

  @Test
  void drainLoopRearmsLingerForSubThresholdLeftoversAndDrainPendingExpedites() {
    RecordingExecutor fanout = RecordingExecutor.manual();
    ManualScheduledExecutor linger = new ManualScheduledExecutor();
    SessionRegistry registry = new SessionRegistry(1, 64 * 1024, 50L, fanout, linger);
    FakeObserver observer = new FakeObserver(true);
    registry.open("app-1", observer, null, 256, 4096, DIRECT);

    // 65 frames flush two full 32-frame batches, leaving 1 sub-threshold frame lingering.
    for (int i = 0; i < 65; i++) {
      assertThat(registry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isEqualTo(1);
    }
    fanout.runAll();
    assertThat(unpackAll(observer.sent)).hasSize(64);
    assertThat(linger.pendingCount()).isEqualTo(1);
    assertThat(linger.recordedDelaysMillis()).containsOnly(50L);

    // drainPending expedites the re-armed linger onto fanout without waiting for the manual timer.
    registry.drainPending(50);
    fanout.runAll();
    assertThat(unpackAll(observer.sent)).hasSize(65);
  }

  private static List<WireFrame> unpackAll(List<WireFrame> frames) {
    List<WireFrame> out = new ArrayList<>();
    for (WireFrame frame : frames) {
      if (frame.tag() == WireFrame.TAG_BATCH) {
        WireCodec.decodeFrameBatch(frame, out::add);
      } else {
        out.add(frame);
      }
    }
    return out;
  }

  private static WireFrame frame(byte tag, int size) {
    byte[] bytes = new byte[Math.max(1, size)];
    bytes[0] = tag;
    return new WireFrame(bytes);
  }

  private static final class FakeObserver extends ServerCallStreamObserver<WireFrame> {

    private final List<WireFrame> sent = new ArrayList<>();
    private Runnable onCancelHandlerInstalled;
    private boolean cancelOnHandlerSet;
    private boolean completedInsideWrite;
    private Runnable readyHandler;
    private boolean failWrites;
    private boolean cancelled;
    private boolean completed;
    private boolean throwReady;
    private Runnable onWrite;
    private boolean inWrite;
    private boolean ready;

    FakeObserver(boolean ready) {
      this.ready = ready;
    }

    @Override
    public void onNext(WireFrame value) {
      if (failWrites) {
        throw new IllegalStateException("stream closed");
      }
      inWrite = true;
      try {
        sent.add(value);
        if (onWrite != null) {
          onWrite.run();
        }
      } finally {
        inWrite = false;
      }
    }

    @Override
    public void onError(Throwable t) {}

    @Override
    public void onCompleted() {
      completed = true;
      completedInsideWrite |= inWrite;
    }

    @Override
    public boolean isCancelled() {
      return cancelled;
    }

    @Override
    public void setOnCancelHandler(Runnable onCancelHandler) {
      if (onCancelHandlerInstalled != null) {
        onCancelHandlerInstalled.run();
      }
      if (cancelOnHandlerSet) {
        onCancelHandler.run();
      }
    }

    @Override
    public void setCompression(String compression) {}

    @Override
    public boolean isReady() {
      if (throwReady) {
        throw new IllegalStateException("observer ready check failed");
      }
      return ready;
    }

    @Override
    public void setOnReadyHandler(Runnable onReadyHandler) {
      this.readyHandler = onReadyHandler;
    }

    void fireReady() {
      readyHandler.run();
    }

    @Override
    public void request(int count) {}

    @Override
    public void setMessageCompression(boolean enable) {}

    @Override
    public void disableAutoInboundFlowControl() {}
  }
}
