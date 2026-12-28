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

import io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.jetbrains.lincheck.datastructures.IntGen;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.datastructures.Param;
import org.jetbrains.lincheck.datastructures.StressOptions;
import org.jetbrains.lincheck.datastructures.Validate;
import org.junit.jupiter.api.Test;

/**
 * Verifies single-writer exclusivity, single completion, and close cleanup on
 * {@link SessionRegistry.Session} without real gRPC I/O or background threads.
 */
@ZetaConcurrencyTest
public class SessionStateLincheckTest {

  private static final WireFrame DECISION = new WireFrame(new byte[] { WireFrame.TAG_DECISION, 1 });
  private static final WireFrame SYNC = new WireFrame(new byte[] { WireFrame.TAG_SYNC, 1, 2, 3, 4 });

  private final ConcurrentLinkedQueue<Runnable> drainTasks = new ConcurrentLinkedQueue<>();
  private final SessionRegistry registry = new SessionRegistry();
  private final StubObserver observer = new StubObserver();
  private final SessionRegistry.Session session = registry.open("app-1", observer, null, 4, 16, drainTasks::add);

  @Operation
  public void offer(@Param(gen = IntGen.class, conf = "0:1") int kind) {
    session.offer(kind == 0 ? DECISION : SYNC);
  }

  @Operation
  public void markReady() {
    observer.ready.set(true);
    session.resume();
  }

  @Operation
  public void markNotReady() {
    observer.ready.set(false);
  }

  @Operation
  public void drainQueued() {
    Runnable task = drainTasks.poll();
    if (task != null) {
      task.run();
    }
  }

  @Operation
  public void closeSession() {
    session.close();
  }

  @Validate
  public void validate() {
    session.close();
    Runnable task;
    while ((task = drainTasks.poll()) != null) {
      task.run();
    }
    assertThat(observer.maxActiveWriters.get()).isLessThanOrEqualTo(1);
    assertThat(observer.writeAfterComplete.get()).isFalse();
    assertThat(observer.completedCount.get()).isEqualTo(1);
    assertThat(session.isClosed()).isTrue();
    assertThat(session.pending()).isZero();
    assertThat(session.pendingBytes()).isZero();
    assertThat(registry.size()).isZero();
  }

  @Test
  void singleWriterAndCompletionInvariants() {
    new StressOptions()
      .actorsBefore(1)
      .threads(3)
      .actorsPerThread(3)
      .actorsAfter(1)
      .iterations(30)
      .invocationsPerIteration(300)
      .check(getClass());
  }

  private static final class StubObserver extends ServerCallStreamObserver<WireFrame> {

    private final AtomicBoolean writeAfterComplete = new AtomicBoolean();
    private final AtomicInteger maxActiveWriters = new AtomicInteger();
    private final AtomicInteger completedCount = new AtomicInteger();
    private final AtomicInteger activeWriters = new AtomicInteger();
    private final AtomicBoolean completed = new AtomicBoolean();
    private final AtomicBoolean ready = new AtomicBoolean(true);

    @Override
    public void onNext(WireFrame value) {
      int writers = activeWriters.incrementAndGet();
      maxActiveWriters.accumulateAndGet(writers, Math::max);
      try {
        if (completed.get()) {
          writeAfterComplete.set(true);
        }
      } finally {
        activeWriters.decrementAndGet();
      }
    }

    @Override
    public void onError(Throwable t) {}

    @Override
    public void onCompleted() {
      completed.set(true);
      completedCount.incrementAndGet();
      if (activeWriters.get() > 0) {
        writeAfterComplete.set(true);
      }
    }

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public void setOnCancelHandler(Runnable onCancelHandler) {}

    @Override
    public void setCompression(String compression) {}

    @Override
    public boolean isReady() {
      return ready.get();
    }

    @Override
    public void setOnReadyHandler(Runnable onReadyHandler) {}

    @Override
    public void request(int count) {}

    @Override
    public void setMessageCompression(boolean enable) {}

    @Override
    public void disableAutoInboundFlowControl() {}
  }
}
