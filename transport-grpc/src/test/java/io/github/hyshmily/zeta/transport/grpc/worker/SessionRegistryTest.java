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
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests for the two per-session outbound bounds: a slow or stalled reader must lose frames rather
 * than grow the Worker's heap, and both the frame count and the payload bytes must be enforced.
 */
class SessionRegistryTest {

  @Test
  void aStalledStreamQueuesUpToTheFrameBoundThenDrops() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, 3, 1024 * 1024);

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
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, 256, 2 * 1024);

    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 1024))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 1024))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 1024))).isFalse();
    assertThat(session.pendingBytes()).isEqualTo(2048);
  }

  @Test
  void drainingReleasesTheByteBudgetItWrote() {
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry registry = new SessionRegistry();
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, 256, 2 * 1024);
    session.offer(frame(WireFrame.TAG_SYNC, 1024));
    session.offer(frame(WireFrame.TAG_SYNC, 1024));

    observer.ready = true;
    session.drain();

    assertThat(observer.sent).hasSize(2);
    assertThat(session.pending()).isZero();
    assertThat(session.pendingBytes()).isZero();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 2048))).isTrue();
  }

  @Test
  void aReadyStreamIsWrittenWithoutQueueing() {
    FakeObserver observer = new FakeObserver(true);
    SessionRegistry.Session session = new SessionRegistry().open(hello("app-1"), observer, 1, 1024);

    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 16))).isTrue();
    assertThat(observer.sent).hasSize(1);
    assertThat(session.pending()).isZero();
  }

  @Test
  void broadcastDropsOnlyForTheStalledSessionAndCountsIt() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver stalled = new FakeObserver(false);
    FakeObserver healthy = new FakeObserver(true);
    registry.open(hello("app-1"), stalled, 1, 1024);
    registry.open(hello("app-1", "app-2"), healthy, 1, 1024);

    assertThat(registry.broadcast("app-1", frame(WireFrame.TAG_DECISION, 8))).isEqualTo(2);
    assertThat(registry.broadcast("app-1", frame(WireFrame.TAG_DECISION, 8))).isEqualTo(1);
    assertThat(registry.dropped()).isEqualTo(1);
    assertThat(stalled.sent).isEmpty();
    assertThat(healthy.sent).hasSize(2);
  }

  @Test
  void closingASessionReleasesItsQueueAndUnregistersIt() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, 8, 1024);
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
    SessionRegistry.Session first = registry.open(hello("app-1", "instance-1"), new FakeObserver(true), 8, 1024);
    SessionRegistry.Session replacement = registry.open(hello("app-1", "instance-1"), new FakeObserver(true), 8, 1024);

    first.close();

    assertThat(registry.size("app-1")).isEqualTo(1);
    assertThat(registry.broadcast("app-1", frame(WireFrame.TAG_DECISION, 8))).isEqualTo(1);
    assertThat(replacement.pending()).isZero();
    assertThat(registry.opened()).isEqualTo(2);
    assertThat(registry.closed()).isEqualTo(1);
  }

  @Test
  void aSyncFloodCannotDisplaceControlFramesAndControlDrainsFirst() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(false);
    SessionRegistry.Session session = registry.open(hello("app-1"), observer, 2, 2048);

    // Fill the sync queue's frame bound, then show that the control plane still accepts a
    // decision and a heartbeat and is written before the queued sync frames.
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 600))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 600))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_SYNC, 600))).isFalse();
    assertThat(session.offer(frame(WireFrame.TAG_DECISION, 4))).isTrue();
    assertThat(session.offer(frame(WireFrame.TAG_HEARTBEAT, 1))).isTrue();
    assertThat(session.pending()).isEqualTo(4);

    observer.ready = true;
    session.drain();

    assertThat(observer.sent)
      .extracting(WireFrame::tag)
      .containsExactly(WireFrame.TAG_DECISION, WireFrame.TAG_HEARTBEAT, WireFrame.TAG_SYNC, WireFrame.TAG_SYNC);
  }

  @Test
  void aFailedWriteClosesTheSessionAndCountsTheDrop() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(true);
    observer.failWrites = true;
    registry.open(hello("app-1"), observer, 8, 1024);

    assertThat(registry.broadcast("app-1", frame(WireFrame.TAG_DECISION, 8))).isZero();
    assertThat(registry.dropped()).isEqualTo(1);
    assertThat(registry.size("app-1")).isZero();
  }

  @Test
  void aSessionCancelledBeforeRegistrationIsNeitherOpenedNorClosed() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver observer = new FakeObserver(true);
    observer.cancelOnHandlerSet = true;

    registry.open(hello("app-1"), observer, 8, 1024);

    assertThat(registry.size()).isZero();
    assertThat(registry.opened()).isZero();
    assertThat(registry.closed()).isZero();
  }

  @Test
  void aSessionThatArrivesAfterCloseAllIsCompletedInsteadOfIndexed() {
    SessionRegistry registry = new SessionRegistry();
    registry.closeAll();

    SessionRegistry.Session session = registry.open(hello("app-1"), new FakeObserver(true), 8, 1024);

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
    registry.open(hello("app-1", "instance-1"), first, 8, 1024);
    registry.open(hello("app-2", "instance-2"), second, 8, 1024);

    registry.closeAll();

    assertThat(first.completed).isTrue();
    assertThat(second.completed).isTrue();
    assertThat(registry.size()).isZero();
    assertThat(registry.opened()).isEqualTo(2);
    assertThat(registry.closed()).isEqualTo(2);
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

  /** A response stream whose readiness the test controls and whose writes it records. */
  private static final class FakeObserver extends ServerCallStreamObserver<WireFrame> {

    private final List<WireFrame> sent = new ArrayList<>();
    private boolean ready;
    private boolean failWrites;
    private boolean cancelOnHandlerSet;
    private boolean completed;

    FakeObserver(boolean ready) {
      this.ready = ready;
    }

    @Override
    public void onNext(WireFrame value) {
      if (failWrites) {
        throw new IllegalStateException("stream closed");
      }
      sent.add(value);
    }

    @Override
    public void onError(Throwable t) {}

    @Override
    public void onCompleted() {
      completed = true;
    }

    @Override
    public boolean isCancelled() {
      return false;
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
      // The registry installs a drain hook; this fake drives drain() from the test instead.
    }

    @Override
    public void request(int count) {}

    @Override
    public void setMessageCompression(boolean enable) {}

    @Override
    public void disableAutoInboundFlowControl() {}
  }
}
