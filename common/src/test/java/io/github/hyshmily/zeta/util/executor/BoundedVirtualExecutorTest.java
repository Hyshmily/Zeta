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
package io.github.hyshmily.zeta.util.executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Tests {@link VirtualThreads} discovery and {@link BoundedVirtualExecutor} bounds and lifecycle. */
@ZetaUnitTest
class BoundedVirtualExecutorTest {

  private static ThreadFactory factory(String prefix) {
    return VirtualThreads.isSupported() ? VirtualThreads.factory(prefix) : new ZetaThreadFactory(prefix);
  }

  @Test
  void virtualThreadsValidatePrefixAndNameThreadsSequentially() {
    assertThatThrownBy(() -> VirtualThreads.factory("  ")).isInstanceOf(IllegalArgumentException.class);
    assertThat(VirtualThreads.supportsUnpinnedMonitors()).isEqualTo(
      VirtualThreads.isSupported() && Runtime.version().feature() >= 24
    );
    if (!VirtualThreads.isSupported()) {
      assertThatThrownBy(() -> VirtualThreads.factory("vt")).isInstanceOf(UnsupportedOperationException.class);
      return;
    }
    ThreadFactory vf = VirtualThreads.factory("zeta-vt");
    Thread first = vf.newThread(() -> {});
    Thread second = vf.newThread(() -> {});
    assertThat(first.getName()).isEqualTo("zeta-vt-0");
    assertThat(second.getName()).isEqualTo("zeta-vt-1");
  }

  @Test
  void constructorValidatesArguments() {
    ThreadFactory tf = factory("bve-val");
    assertThatThrownBy(() -> new BoundedVirtualExecutor(0, 1, tf)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new BoundedVirtualExecutor(1, -1, tf)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new BoundedVirtualExecutor(1, 0, null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void enforcesConcurrencyAndQueueCeilingAndDrainsQueuedTasks() throws Exception {
    BoundedVirtualExecutor executor = new BoundedVirtualExecutor(2, 1, factory("bve-cap"));
    assertThat(executor.getMaxSubmittedTaskCount()).isEqualTo(3);
    CountDownLatch started = new CountDownLatch(2);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch allDone = new CountDownLatch(3);
    AtomicInteger inFlight = new AtomicInteger();
    AtomicInteger peak = new AtomicInteger();

    for (int i = 0; i < 3; i++) {
      executor.execute(() -> {
        int current = inFlight.incrementAndGet();
        peak.accumulateAndGet(current, Math::max);
        started.countDown();
        try {
          release.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        } finally {
          inFlight.decrementAndGet();
          allDone.countDown();
        }
      });
    }

    assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(executor.getSubmittedTasksCount()).isEqualTo(3);
    assertThatThrownBy(() -> executor.execute(() -> {})).isInstanceOf(RejectedExecutionException.class);

    release.countDown();
    assertThat(allDone.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(peak.get()).isLessThanOrEqualTo(2);
    executor.shutdownGracefully();
    assertThat(executor.getSubmittedTasksCount()).isZero();
  }

  @Test
  void spawnsFreshThreadPerTaskWithoutThreadLocalCarryover() throws Exception {
    BoundedVirtualExecutor executor = new BoundedVirtualExecutor(1, 4, factory("bve-fresh"));
    ThreadLocal<String> local = new ThreadLocal<>();
    List<Thread> threads = java.util.Collections.synchronizedList(new ArrayList<>());
    List<String> observed = java.util.Collections.synchronizedList(new ArrayList<>());
    CountDownLatch firstDone = new CountDownLatch(1);
    CountDownLatch secondDone = new CountDownLatch(1);

    executor.execute(() -> {
      threads.add(Thread.currentThread());
      observed.add(String.valueOf(local.get()));
      local.set("leaked");
      firstDone.countDown();
    });
    assertThat(firstDone.await(5, TimeUnit.SECONDS)).isTrue();

    executor.execute(() -> {
      threads.add(Thread.currentThread());
      observed.add(String.valueOf(local.get()));
      secondDone.countDown();
    });
    assertThat(secondDone.await(5, TimeUnit.SECONDS)).isTrue();

    assertThat(threads.get(0)).isNotSameAs(threads.get(1));
    assertThat(observed).containsExactly("null", "null");
    executor.shutdownGracefully();
  }

  @Test
  void appliesDecoratorOnSubmitterAndReportsFailuresToErrorListener() throws Exception {
    AtomicReference<String> errorContext = new AtomicReference<>();
    AtomicReference<Throwable> errorCause = new AtomicReference<>();
    CountDownLatch failed = new CountDownLatch(1);
    Thread submitter = Thread.currentThread();
    AtomicBoolean decoratedOnSubmitter = new AtomicBoolean();
    AtomicBoolean ranWrapped = new AtomicBoolean();
    BoundedVirtualExecutor executor = new BoundedVirtualExecutor(1, 1, factory("bve-err"), (ctx, err) -> {
      errorContext.set(ctx);
      errorCause.set(err);
      failed.countDown();
    });
    executor.setTaskDecorator(task -> {
      decoratedOnSubmitter.set(Thread.currentThread() == submitter);
      return () -> {
        ranWrapped.set(true);
        task.run();
      };
    });

    executor.execute(() -> {
      throw new IllegalStateException("boom");
    });

    assertThat(failed.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(decoratedOnSubmitter).isTrue();
    assertThat(ranWrapped).isTrue();
    assertThat(errorContext.get()).contains("BoundedVirtualExecutor");
    assertThat(errorCause.get()).isInstanceOf(IllegalStateException.class).hasMessage("boom");
    executor.shutdownGracefully();
  }

  @Test
  void shutdownNowDrainsQueueInterruptsActiveAndRejectsNewWork() throws Exception {
    BoundedVirtualExecutor executor = new BoundedVirtualExecutor(1, 2, factory("bve-stop"));
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch interrupted = new CountDownLatch(1);
    executor.execute(() -> {
      started.countDown();
      try {
        new CountDownLatch(1).await();
      } catch (InterruptedException e) {
        interrupted.countDown();
        Thread.currentThread().interrupt();
      }
    });
    assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
    executor.execute(() -> {});
    executor.execute(() -> {});

    List<Runnable> drained = executor.shutdownNow();
    assertThat(drained).hasSize(2);
    assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
    assertThatThrownBy(() -> executor.execute(() -> {})).isInstanceOf(RejectedExecutionException.class);
    executor.shutdownGracefully();
    assertThat(executor.getSubmittedTasksCount()).isZero();
  }

  @Test
  void shutdownGracefullyRestoresInterruptFlagWhenInterruptedWhileWaiting() throws Exception {
    BoundedVirtualExecutor executor = new BoundedVirtualExecutor(1, 0, factory("bve-intr"));
    CountDownLatch started = new CountDownLatch(1);
    executor.execute(() -> {
      started.countDown();
      try {
        new CountDownLatch(1).await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
    assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

    ExecutorService waiter = Executors.newSingleThreadExecutor(factory("bve-waiter"));
    try {
      AtomicBoolean interruptPreserved = new AtomicBoolean();
      CountDownLatch exiting = new CountDownLatch(1);
      Future<?> done = waiter.submit(() -> {
        Thread.currentThread().interrupt();
        executor.shutdownGracefully();
        interruptPreserved.set(Thread.currentThread().isInterrupted());
        exiting.countDown();
      });
      done.get(5, TimeUnit.SECONDS);
      assertThat(exiting.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(interruptPreserved).isTrue();
    } finally {
      waiter.shutdownNow();
    }
  }
}
