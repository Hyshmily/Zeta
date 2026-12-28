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
import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link SessionRegistry} bounds, single-writer drain, greeting ordering, and lifecycle. */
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

    assertThat(observer.sent).hasSize(2);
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

    assertThat(session.offer(large)).as("a remaining budget smaller than one frame rejects it").isFalse();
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

    assertThat(observer.sent).hasSize(2);
    assertThat(session.pending()).isZero();
  }

  @Test
  void drainYieldsAfterBudgetAndReschedules() {
    RecordingExecutor executor = RecordingExecutor.manual();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = new SessionRegistry().open("app-1", observer, null, 256, 1 << 20, executor);
    for (int i = 0; i < 40; i++) {
      session.offer(frame(WireFrame.TAG_DECISION, 8));
    }
    executor.runAll();

    observer.ready = true;
    session.drain(16);

    assertThat(observer.sent).hasSize(16);
    assertThat(session.pending()).isEqualTo(24);
    assertThat(executor.pendingCount()).isEqualTo(1);

    executor.runAll();

    assertThat(observer.sent).hasSize(40);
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
    assertThat(observer.sent)
      .extracting(WireFrame::tag)
      .containsExactly(WireFrame.TAG_HEARTBEAT, WireFrame.TAG_DECISION);

    FakeObserver tight = new FakeObserver(false);
    SessionRegistry tightRegistry = new SessionRegistry();
    tightRegistry.open("app-2", tight, frame(WireFrame.TAG_HEARTBEAT, 4), 1, 1024, DIRECT);
    assertThat(tightRegistry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isZero();
    assertThat(tightRegistry.dropped()).isEqualTo(1);

    tight.ready = true;
    tight.fireReady();
    assertThat(tight.sent).extracting(WireFrame::tag).containsExactly(WireFrame.TAG_HEARTBEAT);
  }

  @Test
  void refusedDrainReportsLostFrameAndOnReadyUsesExecutor() {
    RecordingExecutor refusing = RecordingExecutor.manual().rejectAll();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    SessionRegistry.Session session = registry.open("app-1", observer, null, 8, 1024, refusing);
    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();

    observer.ready = true;
    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isFalse();
    assertThat(observer.sent).isEmpty();
    assertThat(registry.size()).isZero();

    RecordingExecutor manual = RecordingExecutor.manual();
    FakeObserver readyObserver = new FakeObserver(false);
    SessionRegistry.Session queued = new SessionRegistry().open("app-2", readyObserver, null, 8, 1024, manual);
    queued.offer(frame(WireFrame.TAG_DECISION, 8));
    manual.runAll();
    readyObserver.ready = true;
    readyObserver.fireReady();

    assertThat(readyObserver.sent).isEmpty();
    assertThat(manual.pendingCount()).isEqualTo(1);
    manual.runAll();
    assertThat(readyObserver.sent).hasSize(1);
  }

  @Test
  void broadcastExcludeAndSenderForTargetExpectedSessions() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver first = new FakeObserver(true);
    FakeObserver second = new FakeObserver(true);
    SessionRegistry.Session firstSession = registry.open("instance-1", first, null, 8, 1024, DIRECT);
    registry.open("instance-2", second, null, 8, 1024, DIRECT);

    assertThat(registry.broadcast(frame(WireFrame.TAG_SYNC, 8), "instance-1")).isEqualTo(1);
    assertThat(first.sent).isEmpty();
    assertThat(second.sent).hasSize(1);

    FrameSender targeted = registry.senderFor(firstSession);
    assertThat(targeted.send(frame(WireFrame.TAG_HOT_SNAPSHOT, 8))).isEqualTo(1);
    assertThat(first.sent).hasSize(1);
    assertThat(second.sent).hasSize(1);

    firstSession.close();
    assertThat(targeted.send(frame(WireFrame.TAG_HOT_SNAPSHOT, 8))).isZero();
    assertThat(registry.dropped()).isEqualTo(1);
  }

  @Test
  void broadcastDropsOnlyForStalledSessionAndDisplacedClosePreservesReplacement() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver stalled = new FakeObserver(false);
    FakeObserver healthy = new FakeObserver(true);
    registry.open("app-1", stalled, null, 1, 1024, DIRECT);
    registry.open("app-2", healthy, null, 1, 1024, DIRECT);

    assertThat(registry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isEqualTo(2);
    assertThat(registry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isEqualTo(1);
    assertThat(registry.dropped()).isEqualTo(1);
    assertThat(stalled.sent).isEmpty();
    assertThat(healthy.sent).hasSize(2);

    SessionRegistry displacement = new SessionRegistry();
    SessionRegistry.Session original = displacement.open("instance-1", new FakeObserver(true), null, 8, 1024, DIRECT);
    SessionRegistry.Session replacement = displacement.open(
      "instance-1",
      new FakeObserver(true),
      null,
      8,
      1024,
      DIRECT
    );
    original.close();

    assertThat(displacement.size()).isEqualTo(1);
    assertThat(displacement.broadcast(frame(WireFrame.TAG_DECISION, 8))).isEqualTo(1);
    assertThat(replacement.pending()).isZero();
    assertThat(displacement.opened()).isEqualTo(2);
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
    assertThat(observer.sent)
      .extracting(WireFrame::tag)
      .containsExactly(WireFrame.TAG_DECISION, WireFrame.TAG_HEARTBEAT, WireFrame.TAG_SYNC, WireFrame.TAG_SYNC);
  }

  @Test
  void failedOrCancelledWritesCloseOrRefuseAndPreCancelSkipsRegistration() {
    SessionRegistry failingRegistry = new SessionRegistry();
    FakeObserver failing = new FakeObserver(true);
    failing.failWrites = true;
    failingRegistry.open("app-1", failing, null, 8, 1024, DIRECT);
    assertThat(failingRegistry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isZero();
    assertThat(failingRegistry.dropped()).isEqualTo(1);
    assertThat(failingRegistry.size()).isZero();

    FakeObserver cancelled = new FakeObserver(true);
    cancelled.cancelled = true;
    SessionRegistry cancelledRegistry = new SessionRegistry();
    cancelledRegistry.open("app-1", cancelled, null, 8, 1024, DIRECT);
    assertThat(cancelledRegistry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isZero();
    assertThat(cancelled.sent).isEmpty();

    SessionRegistry preCancelledRegistry = new SessionRegistry();
    FakeObserver preCancelled = new FakeObserver(true);
    preCancelled.cancelOnHandlerSet = true;
    preCancelledRegistry.open("app-1", preCancelled, null, 8, 1024, DIRECT);
    assertThat(preCancelledRegistry.size()).isZero();
    assertThat(preCancelledRegistry.opened()).isZero();
  }

  @Test
  void openIfAcceptingReturnsNullWithoutCompletingWhenRefused() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(true);

    SessionRegistry.Session refused = registry.openIfAccepting("app-1", observer, null, 8, 1024, DIRECT, () -> false);

    assertThat(refused).isNull();
    assertThat(observer.completed).isFalse();
    assertThat(registry.size()).isZero();
    assertThat(registry.opened()).isZero();

    // Flipping accepting false during handler setup leaves completion suppressed for caller onError.
    boolean[] accepting = { true };
    FakeObserver racing = new FakeObserver(true);
    racing.onCancelHandlerInstalled = () -> accepting[0] = false;
    SessionRegistry.Session raced = registry.openIfAccepting(
      "app-2",
      racing,
      null,
      8,
      1024,
      DIRECT,
      () -> accepting[0]
    );
    assertThat(raced).isNull();
    assertThat(racing.completed).isFalse();
    assertThat(registry.size()).isZero();
  }

  @Test
  void closeAllCompletesRegisteredSessionsAndRejectsLateArrivals() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver first = new FakeObserver(true);
    FakeObserver second = new FakeObserver(true);
    SessionRegistry.Session session = registry.open("instance-1", first, null, 8, 1024, DIRECT);
    registry.open("instance-2", second, null, 8, 1024, DIRECT);

    registry.closeAll();

    assertThat(first.completed).isTrue();
    assertThat(second.completed).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isFalse();
    assertThat(session.pending()).isZero();
    assertThat(registry.size()).isZero();
    assertThat(registry.opened()).isEqualTo(2);

    SessionRegistry.Session late = registry.open("instance-3", new FakeObserver(true), null, 8, 1024, DIRECT);
    assertThat(late.isClosed()).isTrue();
    assertThat(registry.size()).isZero();
    assertThat(registry.opened()).isEqualTo(2);
  }

  @Test
  void closeDuringLastBudgetedFrameCompletesAndStalledOffersSkipScheduling() {
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    int budget = 64;
    SessionRegistry.Session session = registry.open("app-1", observer, null, budget, 1 << 20, DIRECT);
    for (int i = 0; i < budget; i++) {
      assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();
    }
    int[] writes = { 0 };
    observer.onWrite = () -> {
      if (++writes[0] == budget) {
        session.close();
      }
    };
    observer.ready = true;
    observer.fireReady();
    assertThat(observer.completed).isTrue();
    assertThat(registry.size()).isZero();

    RecordingExecutor executor = RecordingExecutor.manual();
    FakeObserver stalled = new FakeObserver(false);
    SessionRegistry.Session backlogged = new SessionRegistry().open("app-2", stalled, null, 64, 1 << 20, executor);
    for (int i = 0; i < 8; i++) {
      assertThat(backlogged.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();
    }
    assertThat(executor.pendingCount()).isZero();
    assertThat(backlogged.pending()).isEqualTo(8);
    stalled.ready = true;
    backlogged.drain(64);
    assertThat(stalled.sent).hasSize(8);
    assertThat(backlogged.pending()).isZero();
  }

  @Test
  void shardedFanoutBundlesControlAndSyncSeparatelyAndPreservesControlPriority() {
    RecordingExecutor fanout = RecordingExecutor.manual();
    SessionRegistry registry = new SessionRegistry(1, 64 * 1024, fanout);
    FakeObserver obs1 = new FakeObserver(false);
    FakeObserver obs2 = new FakeObserver(false);
    SessionRegistry.Session s1 = registry.open("app-1", obs1, null, 8, 1024, DIRECT);
    registry.open("app-2", obs2, null, 8, 1024, DIRECT);

    WireFrame sync1 = WireCodec.encodeSync("order", "app-1", 1L, SyncType.INVALIDATE, 1L, 1L, "k1");
    WireFrame sync2 = WireCodec.encodeSync("order", "app-1", 1L, SyncType.INVALIDATE, 2L, 2L, "k2");
    WireFrame dec1 = frame(WireFrame.TAG_DECISION, 8);
    WireFrame dec2 = frame(WireFrame.TAG_DECISION, 8);

    assertThat(registry.broadcast(sync1, "app-1")).isEqualTo(1);
    assertThat(registry.broadcast(sync2, "app-1")).isEqualTo(1);
    assertThat(registry.broadcast(dec1)).isEqualTo(2);
    assertThat(registry.broadcast(dec2)).isEqualTo(2);

    fanout.runAll();

    // app-1 was excluded from both sync frames and received only the bundled control batch.
    assertThat(s1.pending()).isEqualTo(1);
    assertThat(s1.pendingBytes()).isZero();
    // app-2 received one bundled control batch and one bundled sync batch accounted in syncPendingBytes.
    assertThat(obs2.sent).isEmpty();
    obs1.ready = true;
    s1.drain(64);
    assertThat(obs1.sent)
      .singleElement()
      .satisfies(f -> assertThat(f.tag()).isEqualTo(WireFrame.TAG_BATCH));

    obs2.ready = true;
    registry.broadcast(frame(WireFrame.TAG_HEARTBEAT, 4));
    fanout.runAll();
    List<WireFrame> received = obs2.sent;
    assertThat(received).isNotEmpty();
    assertThat(received.get(0).tag()).isEqualTo(WireFrame.TAG_BATCH);
  }

  @Test
  void shardedFanoutKeepsSyncBatchInSyncQueueAndSupportsDrainPending() {
    RecordingExecutor fanout = RecordingExecutor.manual();
    SessionRegistry registry = new SessionRegistry(1, 64 * 1024, fanout);
    FakeObserver obs = new FakeObserver(false);
    SessionRegistry.Session session = registry.open("app-1", obs, null, 8, 1024, DIRECT);

    WireFrame sync1 = WireCodec.encodeSync("order", "app-9", 1L, SyncType.INVALIDATE, 1L, 1L, "k1");
    WireFrame sync2 = WireCodec.encodeSync("order", "app-9", 1L, SyncType.INVALIDATE, 2L, 2L, "k2");
    assertThat(registry.broadcast(sync1)).isEqualTo(1);
    assertThat(registry.broadcast(sync2)).isEqualTo(1);

    fanout.runAll();

    assertThat(session.pending()).isEqualTo(1);
    assertThat(session.pendingBytes()).isGreaterThan(0L);

    // Targeted senderFor delivers in FIFO order after prior control broadcast.
    WireFrame dec = frame(WireFrame.TAG_DECISION, 8);
    WireFrame snap = frame(WireFrame.TAG_HOT_SNAPSHOT, 8);
    assertThat(registry.broadcast(dec)).isEqualTo(1);
    assertThat(registry.senderFor(session).send(snap)).isEqualTo(1);
    fanout.runAll();
    registry.drainPending(100L);

    obs.ready = true;
    session.drain(64);
    assertThat(obs.sent)
      .extracting(WireFrame::tag)
      .containsExactly(WireFrame.TAG_DECISION, WireFrame.TAG_HOT_SNAPSHOT, WireFrame.TAG_BATCH);
    assertThat(session.pendingBytes()).isZero();
    registry.closeAll();
    assertThat(registry.size()).isZero();
  }

  @Test
  void shardedFanoutHandlesMixedExcludesForSmallAndLargeShards() {
    RecordingExecutor fanoutSmall = RecordingExecutor.manual();
    SessionRegistry small = new SessionRegistry(1, 64 * 1024, fanoutSmall);
    FakeObserver a0 = new FakeObserver(true);
    FakeObserver a1 = new FakeObserver(true);
    small.open("a-0", a0, null, 8, 1024, DIRECT);
    small.open("a-1", a1, null, 8, 1024, DIRECT);
    WireFrame s0 = WireCodec.encodeSync("order", "a-0", 1L, SyncType.INVALIDATE, 1L, 1L, "k1");
    WireFrame s1 = WireCodec.encodeSync("order", "a-1", 2L, SyncType.INVALIDATE, 2L, 2L, "k2");
    assertThat(small.broadcast(s0, "a-0")).isEqualTo(1);
    assertThat(small.broadcast(s1, "a-1")).isEqualTo(1);
    fanoutSmall.runAll();
    assertThat(a0.sent).containsExactly(s1);
    assertThat(a1.sent).containsExactly(s0);

    RecordingExecutor fanoutLarge = RecordingExecutor.manual();
    SessionRegistry large = new SessionRegistry(1, 64 * 1024, fanoutLarge);
    List<FakeObserver> observers = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      FakeObserver obs = new FakeObserver(true);
      observers.add(obs);
      large.open("a-" + i, obs, null, 8, 1024, DIRECT);
    }
    assertThat(large.broadcast(s0, "a-0")).isEqualTo(5);
    assertThat(large.broadcast(s1, "a-1")).isEqualTo(5);
    fanoutLarge.runAll();
    assertThat(observers).allSatisfy(obs ->
      assertThat(obs.sent)
        .singleElement()
        .satisfies(f -> assertThat(f.tag()).isEqualTo(WireFrame.TAG_BATCH))
    );
  }

  @Test
  void fanoutShardRecoversDrainingStateAfterUncaughtObserverThrow() {
    RecordingExecutor fanout = RecordingExecutor.manual();
    SessionRegistry registry = new SessionRegistry(1, 64 * 1024, fanout);
    FakeObserver observer = new FakeObserver(true);
    registry.open("app-1", observer, null, 8, 1024, DIRECT);

    observer.throwReady = true;
    // Two TAG_BATCH frames ensure controlQueue stays non-empty when the first batch throws.
    WireFrame first = WireCodec.encodeFrameBatch(new WireFrame[] { frame(WireFrame.TAG_DECISION, 8) }, 1);
    WireFrame second = WireCodec.encodeFrameBatch(new WireFrame[] { frame(WireFrame.TAG_DECISION, 8) }, 1);
    WireFrame third = frame(WireFrame.TAG_DECISION, 8);
    assertThat(registry.broadcast(first)).isEqualTo(1);
    assertThat(registry.broadcast(second)).isEqualTo(1);
    assertThatThrownBy(fanout::runAll).isInstanceOf(IllegalStateException.class);

    observer.throwReady = false;
    assertThat(registry.broadcast(third)).isEqualTo(1);
    assertThat(fanout.pendingCount()).isEqualTo(1);
    fanout.runAll();
    assertThat(observer.sent).hasSize(2);
    assertThat(observer.sent.get(0)).isSameAs(second);
    assertThat(observer.sent.get(1)).isSameAs(third);
    registry.drainPending(500);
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
