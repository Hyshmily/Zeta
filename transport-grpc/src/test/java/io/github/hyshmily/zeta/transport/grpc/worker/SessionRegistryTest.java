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

import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import org.junit.jupiter.api.Test;

/**
 * Tests for the per-session outbound bounds and the single-writer drain: a slow or stalled reader
 * must lose frames rather than grow the Worker's heap, both the frame count and the payload bytes
 * must be enforced, an offering thread must never write on behalf of a session with a backlog, and
 * the greeting a session opens with must precede everything broadcast to it.
 */
class SessionRegistryTest {

  private static final Executor DIRECT = Runnable::run;

  @Test
  void aStalledStreamQueuesUpToTheFrameBoundThenDrops() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, 3, 1024 * 1024, DIRECT);

    for (int i = 0; i < 3; i++) {
      assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();
    }
    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isFalse();
    assertThat(session.pending()).isEqualTo(3);
    assertThat(registry.dropped()).isZero();
  }

  @Test
  void theByteBoundStopsAFewLargeSyncPayloads() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(false);
    // 2 KiB of room: one 1 KiB frame fits twice, the third would exceed the bound.
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, 256, 2 * 1024, DIRECT);

    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 1024))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 1024))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 1024))).isFalse();
    assertThat(session.pendingBytes()).isEqualTo(2048);
  }

  @Test
  void drainingReleasesTheByteBudgetItWrote() {
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, 256, 2 * 1024, DIRECT);
    session.offer(frame(WireFrame.TAG_SYNC, 1024));
    session.offer(frame(WireFrame.TAG_SYNC, 1024));

    observer.ready = true;
    session.drain(64);

    assertThat(observer.sent).hasSize(2);
    assertThat(session.pending()).isZero();
    assertThat(session.pendingBytes()).isZero();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 2048))).isTrue();
  }

  @Test
  void aReadyStreamIsWrittenWithoutQueueing() {
    FakeObserver observer = new FakeObserver(true);
    SessionRegistry.Session session = new SessionRegistry().open(hello("app-1"), observer, null, 1, 1024, DIRECT);

    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 16))).isTrue();
    assertThat(observer.sent).hasSize(1);
    assertThat(session.pending()).isZero();
  }

  /**
   * The fan-out cost per session is one short critical section: an offering thread that finds a
   * backlog schedules the drain and returns without writing the peer's queued frames itself.
   */
  @Test
  void anOfferToASessionWithABacklogDoesNotWriteOnTheOfferingThread() {
    ManualExecutor executor = new ManualExecutor();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, 64, 1 << 20, executor);

    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();
    observer.ready = true;
    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();

    assertThat(observer.sent).isEmpty();
    assertThat(executor.size()).isEqualTo(1);

    executor.runAll();

    assertThat(observer.sent).hasSize(2);
    assertThat(session.pending()).isZero();
  }

  /** A ready but far-behind peer yields the drain thread after its budget and is re-queued. */
  @Test
  void aDrainYieldsAfterItsBudgetAndReschedules() {
    ManualExecutor executor = new ManualExecutor();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, 256, 1 << 20, executor);
    for (int i = 0; i < 40; i++) {
      session.offer(frame(WireFrame.TAG_DECISION, 8));
    }
    executor.runAll();

    observer.ready = true;
    session.drain(16);

    assertThat(observer.sent).hasSize(16);
    assertThat(session.pending()).isEqualTo(24);
    assertThat(executor.size()).isEqualTo(1);

    executor.runAll();

    assertThat(observer.sent).hasSize(40);
    assertThat(session.pending()).isZero();
  }

  /**
   * A close that lands while a write is in flight defers {@code onCompleted} to the drain that owns
   * the stream: the gRPC observer forbids completing a call from inside its own {@code onNext}.
   */
  @Test
  void aCloseDuringAWriteCompletesOnlyAfterTheDrainReleasesTheWriter() {
    FakeObserver observer = new FakeObserver(true);
    SessionRegistry registry = new SessionRegistry();
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, 8, 1024, DIRECT);
    observer.onWrite = session::close;

    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();

    assertThat(observer.completedInsideWrite).isFalse();
    assertThat(observer.completed).isTrue();
    assertThat(registry.size()).isZero();
  }

  /**
   * The greeting a session opens with is queued before the session is published, so a decision
   * broadcast in the same instant lands behind it instead of overtaking a heartbeat the App has not
   * recorded yet.
   */
  @Test
  void theGreetingIsWrittenBeforeAnyFrameBroadcastToTheSession() {
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    WireFrame greeting = frame(WireFrame.TAG_HEARTBEAT, 4);
    registry.open(hello("app-1"), observer, greeting, 8, 1024, DIRECT);

    assertThat(registry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isEqualTo(1);

    observer.ready = true;
    observer.fireReady();

    assertThat(observer.sent)
      .extracting(WireFrame::tag)
      .containsExactly(WireFrame.TAG_HEARTBEAT, WireFrame.TAG_DECISION);
  }

  /** A full control queue counts the broadcast as dropped; the greeting it was queued behind survives. */
  @Test
  void aFullQueueDropsTheBroadcastButNeverTheGreeting() {
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    WireFrame greeting = frame(WireFrame.TAG_HEARTBEAT, 4);
    registry.open(hello("app-1"), observer, greeting, 1, 1024, DIRECT);

    assertThat(registry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isZero();
    assertThat(registry.dropped()).isEqualTo(1);

    observer.ready = true;
    observer.fireReady();

    assertThat(observer.sent).extracting(WireFrame::tag).containsExactly(WireFrame.TAG_HEARTBEAT);
  }

  /** A drain pool that refuses the task must fail the offer: the frame is gone, not sent. */
  @Test
  void anOfferWhoseDrainIsRefusedReportsTheFrameLost() {
    Executor refusing = command -> {
      throw new RejectedExecutionException("pool shut down");
    };
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, 8, 1024, refusing);

    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();

    observer.ready = true;
    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isFalse();
    assertThat(observer.sent).isEmpty();
    assertThat(registry.size()).isZero();
  }

  /** The readiness callback hands the backlog to the drain pool; it never writes on its own thread. */
  @Test
  void onReadyDrainsThroughThePoolNotTheCallbackThread() {
    ManualExecutor executor = new ManualExecutor();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, 8, 1024, executor);
    session.offer(frame(WireFrame.TAG_DECISION, 8));
    executor.runAll();
    assertThat(executor.size()).isZero();

    observer.ready = true;
    observer.fireReady();

    assertThat(observer.sent).isEmpty();
    assertThat(executor.size()).isEqualTo(1);

    executor.runAll();

    assertThat(observer.sent).hasSize(1);
    assertThat(session.pending()).isZero();
  }

  @Test
  void broadcastDropsOnlyForTheStalledSessionAndCountsIt() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver stalled = new FakeObserver(false);
    FakeObserver healthy = new FakeObserver(true);
    registry.open(hello("app-1"), stalled, null, 1, 1024, DIRECT);
    registry.open(hello("app-1", "app-2"), healthy, null, 1, 1024, DIRECT);

    assertThat(registry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isEqualTo(2);
    assertThat(registry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isEqualTo(1);
    assertThat(registry.dropped()).isEqualTo(1);
    assertThat(stalled.sent).isEmpty();
    assertThat(healthy.sent).hasSize(2);
  }

  @Test
  void closingASessionReleasesItsQueueAndUnregistersIt() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, 8, 1024, DIRECT);
    session.offer(frame(WireFrame.TAG_DECISION, 8));

    session.close();

    assertThat(registry.size()).isZero();
    // A closed session refuses new frames rather than buffering for a stream nobody reads.
    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isFalse();
    assertThat(session.pending()).isZero();
  }

  @Test
  void closingADisplacedSessionDoesNotRemoveItsReplacement() {
    SessionRegistry registry = new SessionRegistry();
    SessionRegistry.Session first = registry.open(
      hello("app-1", "instance-1"),
      new FakeObserver(true),
      null,
      8,
      1024,
      DIRECT
    );
    SessionRegistry.Session replacement = registry.open(
      hello("app-1", "instance-1"),
      new FakeObserver(true),
      null,
      8,
      1024,
      DIRECT
    );

    first.close();

    assertThat(registry.size()).isEqualTo(1);
    assertThat(registry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isEqualTo(1);
    assertThat(replacement.pending()).isZero();
    assertThat(registry.opened()).isEqualTo(2);
    assertThat(registry.closed()).isEqualTo(1);
  }

  @Test
  void aSyncFloodCannotDisplaceControlFramesAndControlDrainsFirst() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, 2, 2048, DIRECT);

    // Fill the sync queue's frame bound, then show that the control plane still accepts a
    // decision and a heartbeat and is written before the queued sync frames.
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
  void aFailedWriteClosesTheSessionAndCountsTheDrop() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(true);
    observer.failWrites = true;
    registry.open(hello("app-1"), observer, null, 8, 1024, DIRECT);

    assertThat(registry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isZero();
    assertThat(registry.dropped()).isEqualTo(1);
    assertThat(registry.size()).isZero();
  }

  /** A cancelled call accepts nothing; a write to it must be reported as lost, not counted as sent. */
  @Test
  void aCancelledCallRefusesTheWriteItWouldSwallow() {
    FakeObserver observer = new FakeObserver(true);
    observer.cancelled = true;
    SessionRegistry registry = new SessionRegistry();
    registry.open(hello("app-1"), observer, null, 8, 1024, DIRECT);

    assertThat(registry.broadcast(frame(WireFrame.TAG_DECISION, 8))).isZero();
    assertThat(observer.sent).isEmpty();
  }

  @Test
  void aSessionCancelledBeforeRegistrationIsNeitherOpenedNorClosed() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(true);
    observer.cancelOnHandlerSet = true;

    registry.open(hello("app-1"), observer, null, 8, 1024, DIRECT);

    assertThat(registry.size()).isZero();
    assertThat(registry.opened()).isZero();
    assertThat(registry.closed()).isZero();
  }

  @Test
  void aSessionThatArrivesAfterCloseAllIsCompletedInsteadOfIndexed() {
    SessionRegistry registry = new SessionRegistry();
    registry.closeAll();

    SessionRegistry.Session session = registry.open(hello("app-1"), new FakeObserver(true), null, 8, 1024, DIRECT);

    assertThat(session.isClosed()).isTrue();
    assertThat(registry.size()).isZero();
    assertThat(registry.opened()).isZero();
    assertThat(registry.closed()).isZero();
  }

  @Test
  void closeAllCompletesEveryRegisteredSession() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver first = new FakeObserver(true);
    FakeObserver second = new FakeObserver(true);
    registry.open(hello("app-1", "instance-1"), first, null, 8, 1024, DIRECT);
    registry.open(hello("app-2", "instance-2"), second, null, 8, 1024, DIRECT);

    registry.closeAll();

    assertThat(first.completed).isTrue();
    assertThat(second.completed).isTrue();
    assertThat(registry.size()).isZero();
    assertThat(registry.opened()).isEqualTo(2);
    assertThat(registry.closed()).isEqualTo(2);
  }

  /**
   * A close that lands while the drain writes its last budgeted frame is delegated to the drain
   * (the drain owns the writer token, and {@code onCompleted} may not race an in-flight
   * {@code onNext}), so the budget-exhausted exit has to claim the completion itself: leaving
   * through that branch with only the token cleared leaves the session registered forever.
   */
  @Test
  void aCloseDuringTheLastBudgetedFrameStillCompletesTheStream() {
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    // A backlog that exactly fills one scheduled pass, so the write that closes the session is the
    // one that exhausts the budget.
    int budget = 64;
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, budget, 1 << 20, DIRECT);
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
    assertThat(registry.closed()).isEqualTo(1);
  }

  /**
   * A stalled stream is woken by its {@code onReady} callback, so an offer has nothing to schedule:
   * the task would see {@code !isReady()} and exit, and one task per broadcast frame is exactly what
   * turns one slow App into load on the executor every healthy App's uplink callback shares.
   */
  @Test
  void offersToANotReadyStreamDoNotScheduleADrainPerFrame() {
    ManualExecutor executor = new ManualExecutor();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, null, 64, 1 << 20, executor);

    for (int i = 0; i < 8; i++) {
      assertThat(session.offer(frame(WireFrame.TAG_DECISION, 8))).isTrue();
    }

    assertThat(executor.size()).isZero();
    assertThat(session.pending()).isEqualTo(8);

    // Readiness is what starts the drain, and the queued frames leave together.
    observer.ready = true;
    session.drain(64);

    assertThat(observer.sent).hasSize(8);
    assertThat(session.pending()).isZero();
  }

  private static TransportMethods.Hello hello(String appName) {
    return hello(appName, "instance-1");
  }

  private static TransportMethods.Hello hello(String appName, String instanceId) {
    return new TransportMethods.Hello(appName, instanceId);
  }

  private static WireFrame frame(byte tag, int size) {
    byte[] bytes = new byte[Math.max(1, size)];
    bytes[0] = tag;
    return new WireFrame(bytes);
  }

  /** A single-threaded executor the test runs explicitly, so scheduling is observable. */
  private static final class ManualExecutor implements Executor {

    private final ArrayDeque<Runnable> tasks = new ArrayDeque<>();

    @Override
    public void execute(Runnable command) {
      tasks.addLast(command);
    }

    int size() {
      return tasks.size();
    }

    void runAll() {
      Runnable task;
      while ((task = tasks.pollFirst()) != null) {
        task.run();
      }
    }
  }

  /** A response stream whose readiness the test controls and whose writes it records. */
  private static final class FakeObserver extends ServerCallStreamObserver<WireFrame> {

    private final List<WireFrame> sent = new ArrayList<>();
    private boolean ready;
    private boolean cancelled;
    private boolean failWrites;
    private boolean cancelOnHandlerSet;
    private boolean completed;
    private boolean inWrite;
    private boolean completedInsideWrite;
    private Runnable onWrite;
    private Runnable readyHandler;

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
      // Models a call cancelled before the service installed its handler.
      if (cancelOnHandlerSet) {
        onCancelHandler.run();
      }
    }

    @Override
    public void setCompression(String compression) {}

    @Override
    public boolean isReady() {
      return ready;
    }

    @Override
    public void setOnReadyHandler(Runnable onReadyHandler) {
      // The registry installs a drain hook; the test drives it through fireReady().
      this.readyHandler = onReadyHandler;
    }

    /** Simulates gRPC reporting the stream ready again after a stall. */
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
