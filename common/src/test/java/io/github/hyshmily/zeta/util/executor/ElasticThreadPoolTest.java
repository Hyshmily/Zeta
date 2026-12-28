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

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link ElasticThreadPool}.
 *
 * <p>Verifies the Tomcat-style execution ordering (core → max → queue → reject),
 * the {@code submittedTasksCount} accounting, the {@link ElasticTaskQueue#force}
 * fallback, and the rejection path.
 */
@ZetaContractTest
@SuppressWarnings({ "FutureReturnValueIgnored" })
class ElasticThreadPoolTest {

  private ElasticThreadPool newExecutor(int core, int max, int queueCapacity) {
    return newExecutor(core, max, queueCapacity, (r, e) -> {
      throw new RejectedExecutionException("Test rejection");
    });
  }

  private ElasticThreadPool newExecutor(int core, int max, int queueCapacity, RejectedExecutionHandler handler) {
    return new ElasticThreadPool(
      core,
      max,
      60L,
      TimeUnit.SECONDS,
      queueCapacity,
      new ZetaThreadFactory("test-standard-executor"),
      handler
    );
  }

  /** A null command must fail before the admission increment, or the slot leaks forever. */
  @Test
  void nullCommand_shouldThrowWithoutLeakingSubmittedCount() {
    var executor = newExecutor(1, 4, 100);
    try {
      assertThatThrownBy(() -> executor.execute(null)).isInstanceOf(NullPointerException.class);
      assertThat(executor.getSubmittedTasksCount()).isZero();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void firstTask_shouldCreateThreadImmediately() throws Exception {
    // submittedCount(1) > poolSize(0) → queue.offer() returns false → worker created.
    var executor = newExecutor(1, 4, 100);
    var started = new CountDownLatch(1);
    try {
      executor.execute(() -> started.countDown());
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.getPoolSize()).isGreaterThanOrEqualTo(1);
      assertThat(executor.getQueue()).isEmpty();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void shutdownGracefully_drainsQueuedTasksBeforeTermination() throws Exception {
    var executor = newExecutor(1, 1, 10);
    var started = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var queuedRan = new CountDownLatch(1);
    try {
      executor.execute(() -> {
        started.countDown();
        try {
          release.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
      executor.execute(queuedRan::countDown);

      ExecutorService shutdownPool = Executors.newSingleThreadExecutor();
      try {
        Future<?> shutdown = shutdownPool.submit(executor::shutdownGracefully);
        release.countDown();
        shutdown.get(5, TimeUnit.SECONDS);
      } finally {
        shutdownPool.shutdownNow();
      }

      assertThat(queuedRan.await(1, TimeUnit.SECONDS)).as("queued task drains").isTrue();
      assertThat(executor.isTerminated()).isTrue();
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void threadCreation_precedesQueueing_untilMaxPool() throws Exception {
    // core=1, max=4: the second task must create a new thread instead of queuing.
    var executor = newExecutor(1, 4, 100);
    var started = new CountDownLatch(2);
    var release = new CountDownLatch(1);
    Runnable blocking = () -> {
      started.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    try {
      executor.execute(blocking);
      executor.execute(blocking);
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.getPoolSize()).isGreaterThanOrEqualTo(2);
      assertThat(executor.getQueue()).isEmpty();
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void tasksQueued_whenPoolAtMax() throws Exception {
    // poolSize == maxPoolSize → queue.offer() returns true → task is queued.
    var executor = newExecutor(1, 2, 100);
    var blockingStarted = new CountDownLatch(2);
    var release = new CountDownLatch(1);
    var queuedRan = new CountDownLatch(1);
    Runnable blocking = () -> {
      blockingStarted.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    try {
      executor.execute(blocking);
      executor.execute(blocking);
      assertThat(blockingStarted.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.getPoolSize()).isEqualTo(2);

      executor.execute(queuedRan::countDown);
      assertThat(executor.getQueue()).hasSize(1);

      release.countDown();
      assertThat(queuedRan.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.getQueue()).isEmpty();
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void rejects_whenSubmittedExceedsMax() throws Exception {
    // cap = queueCapacity(1) + maxThreads(1) = 2; third submission is rejected.
    var executor = newExecutor(1, 1, 1);
    var firstStarted = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    Runnable blocking = () -> {
      firstStarted.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    try {
      executor.execute(blocking);
      assertThat(firstStarted.await(5, TimeUnit.SECONDS)).isTrue();
      executor.execute(() -> {}); // queued — in-flight = 2, within cap
      assertThat(executor.getQueue()).hasSize(1);

      assertThatThrownBy(() -> executor.execute(() -> {})).isInstanceOf(RejectedExecutionException.class);
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void rejectionHandler_shouldBeInvoked() throws Exception {
    var rejected = new AtomicReference<Runnable>();
    var executor = newExecutor(1, 1, 1, (r, e) -> rejected.set(r));
    var firstStarted = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    Runnable blocking = () -> {
      firstStarted.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    Runnable rejectedTask = () -> {};
    try {
      executor.execute(blocking);
      assertThat(firstStarted.await(5, TimeUnit.SECONDS)).isTrue();
      executor.execute(() -> {}); // queued
      executor.execute(rejectedTask); // over cap → handler
      assertThat(rejected.get()).isSameAs(rejectedTask);
      assertThat(executor.getSubmittedTasksCount()).isEqualTo(2);
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void submittedCount_returnsToZero_afterCompletion() throws Exception {
    // cap = queueCapacity(20) + maxThreads(4) = 24 > 20 submitted tasks.
    var executor = newExecutor(2, 4, 20);
    var tasks = new AtomicInteger(0);
    var done = new CountDownLatch(20);
    try {
      for (int i = 0; i < 20; i++) {
        executor.execute(() -> {
          tasks.incrementAndGet();
          done.countDown();
        });
      }
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(tasks.get()).isEqualTo(20);
      // The latch is released from inside the task body, but the counter is
      // decremented by ThreadPoolExecutor.afterExecute, which runs after the
      // body returns. Asserting immediately after the latch therefore raced the
      // worker's bookkeeping and failed intermittently. Poll for the drain
      // instead: the counter is only ever conservative (it over-counts while a
      // task is between "body finished" and "afterExecute"), so waiting for zero
      // is both safe and deterministic.
      assertThat(awaitSubmittedCountZero(executor)).as("submittedTasksCount returns to zero after completion").isTrue();
    } finally {
      executor.shutdownNow();
    }
  }

  /**
   * Wait for {@code getSubmittedTasksCount()} to reach zero, bounded so a genuine
   * leak fails the test rather than hanging it.
   *
   * @param executor the pool under test
   * @return true if the counter reached zero within the timeout
   */
  private static boolean awaitSubmittedCountZero(ElasticThreadPool executor) {
    Await.until(() -> executor.getSubmittedTasksCount() == 0, Duration.ofSeconds(5));
    return true;
  }

  @Test
  void force_afterShutdown_shouldReturnFalse() {
    var executor = newExecutor(1, 2, 10);
    ElasticTaskQueue queue = (ElasticTaskQueue) executor.getQueue();
    executor.shutdownNow();
    assertThat(queue.force(() -> {})).isFalse();
  }

  @Test
  void force_duringShutdownTransition_shouldReturnFalse() throws Exception {
    // Pins the defensive termination guard: while the pool is in the STOP transition (a task
    // still running, workers exiting), force() must reject instead of queueing a task that
    // may never be drained.
    var executor = newExecutor(1, 2, 10);
    var firstStarted = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    Runnable blocking = () -> {
      firstStarted.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    ElasticTaskQueue queue = (ElasticTaskQueue) executor.getQueue();
    try {
      executor.execute(blocking);
      assertThat(firstStarted.await(5, TimeUnit.SECONDS)).isTrue();
      executor.shutdownNow();
      assertThat(queue.force(() -> {})).isFalse();
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void tasksQueuedBeforeShutdown_shouldStillRun() throws Exception {
    // Pins the graceful-shutdown guarantee Zeta relies on: ThreadPoolExecutor in SHUTDOWN
    // state keeps draining its queue, so tasks accepted before shutdown() must all complete.
    var executor = newExecutor(2, 4, 1000);
    var executed = new AtomicInteger(0);
    var allDone = new CountDownLatch(20);
    try {
      for (int i = 0; i < 20; i++) {
        executor.execute(() -> {
          executed.incrementAndGet();
          allDone.countDown();
        });
      }
      executor.shutdown();
      assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executed.get()).isEqualTo(20);
      assertThat(executor.getSubmittedTasksCount()).isZero();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void rejectionAfterShutdown_shouldNotLeakSubmittedCount() throws Exception {
    // Pins the symmetric accounting on the force()-throws path: a submission rejected
    // because the pool is shutting down never triggers afterExecute, so execute() must
    // compensate the increment itself. Without the compensation the counter would drift
    // upward by one per rejected submission, polluting the in-flight accounting.
    var executor = newExecutor(1, 2, 10);
    try {
      executor.shutdown();
      assertThatThrownBy(() -> executor.execute(() -> {})).isInstanceOf(RejectedExecutionException.class);
      assertThat(executor.getSubmittedTasksCount()).isZero();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void shutdownNow_shouldRecountDrainedTasks() throws Exception {
    // Pins the symmetric accounting on the shutdownNow() path: tasks returned by
    // shutdownNow() never execute, so afterExecute never fires and the drained batch
    // must compensate their increments. Without the compensation the counter would
    // stay at the number of drained tasks forever.
    var executor = newExecutor(1, 1, 100);
    var firstStarted = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    Runnable blocking = () -> {
      firstStarted.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    try {
      executor.execute(blocking);
      assertThat(firstStarted.await(5, TimeUnit.SECONDS)).isTrue();
      executor.execute(() -> {}); // queued — the only worker is busy with the blocker
      executor.execute(() -> {}); // queued
      executor.shutdownNow(); // drains the two queued tasks
      assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.getSubmittedTasksCount()).isZero();
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  /**
   * An explicit removal while the pool is shutting down still balances its own increment: only the
   * JDK's internal recheck call is skipped, and that distinction is made from the caller frame.
   */
  @Test
  void remove_duringShutdown_shouldStillBalanceSubmittedCount() throws Exception {
    var executor = newExecutor(1, 1, 100);
    var firstStarted = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    Runnable blocking = () -> {
      firstStarted.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    try {
      executor.execute(blocking);
      assertThat(firstStarted.await(5, TimeUnit.SECONDS)).isTrue();
      Runnable queued = () -> {};
      executor.execute(queued);
      assertThat(executor.getSubmittedTasksCount()).isEqualTo(2);

      executor.shutdown();
      assertThat(executor.remove(queued)).isTrue();

      assertThat(executor.getSubmittedTasksCount()).isEqualTo(1);
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void purge_shouldCompensateCancelledQueuedFutures() throws Exception {
    // The JDK's purge removes cancellation through the queue iterator, not through
    // ElasticThreadPool.remove; without the overridden purge each removed Future leaks one
    // admission slot.
    var executor = newExecutor(1, 1, 100);
    var firstStarted = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    Runnable blocking = () -> {
      firstStarted.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    try {
      executor.execute(blocking);
      assertThat(firstStarted.await(5, TimeUnit.SECONDS)).isTrue();
      var cancelled = executor.submit(() -> {});
      executor.submit(() -> {});
      assertThat(executor.getSubmittedTasksCount()).isEqualTo(3);

      assertThat(cancelled.cancel(false)).isTrue();
      executor.purge();

      assertThat(executor.getSubmittedTasksCount()).isEqualTo(2);
      assertThat(executor.getQueue()).hasSize(1);
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  /**
   * A thread factory that throws never reaches reject() or afterExecute. The submission increment
   * must be rolled back by execute's finally, or every failed thread creation leaks an admission
   * slot forever.
   */
  @Test
  void threadFactoryFailure_shouldNotLeakSubmittedCount() {
    var executor = new ElasticThreadPool(
      1,
      1,
      60L,
      TimeUnit.SECONDS,
      10,
      r -> {
        throw new IllegalStateException("factory down");
      },
      (r, e) -> {
        throw new RejectedExecutionException("rejected");
      }
    );
    try {
      assertThatThrownBy(() -> executor.execute(() -> {})).isInstanceOf(IllegalStateException.class);
      assertThat(executor.getSubmittedTasksCount()).isZero();
    } finally {
      executor.shutdownNow();
    }
  }

  /**
   * A forced insert must start a consumer when every core thread has timed out; otherwise the task
   * waits in the queue forever and a later shutdown can never terminate.
   */
  @Test
  void force_afterAllWorkersTimedOut_shouldStartAConsumer() throws Exception {
    var executor = new ElasticThreadPool(
      1,
      1,
      20L,
      TimeUnit.MILLISECONDS,
      10,
      new ZetaThreadFactory("test-timeout-executor"),
      (r, e) -> {
        throw new RejectedExecutionException("rejected");
      }
    );
    executor.allowCoreThreadTimeOut(true);
    ElasticTaskQueue queue = (ElasticTaskQueue) executor.getQueue();
    try {
      // A first task creates the core worker; after it finishes, the keep-alive must drain it.
      CountDownLatch first = new CountDownLatch(1);
      executor.execute(first::countDown);
      assertThat(first.await(5, TimeUnit.SECONDS)).isTrue();
      Await.until(() -> executor.getPoolSize() == 0, Duration.ofSeconds(5));
      assertThat(executor.getPoolSize()).as("the core worker timed out").isZero();

      CountDownLatch forced = new CountDownLatch(1);
      assertThat(queue.force(forced::countDown)).isTrue();
      assertThat(forced.await(5, TimeUnit.SECONDS)).as("force started a consumer").isTrue();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void force_shouldAcceptTask_whenRunning() throws Exception {
    var executor = newExecutor(1, 1, 10);
    var firstStarted = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var forcedRan = new CountDownLatch(1);
    Runnable blocking = () -> {
      firstStarted.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    ElasticTaskQueue queue = (ElasticTaskQueue) executor.getQueue();
    try {
      executor.execute(blocking);
      assertThat(firstStarted.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(queue.force(forcedRan::countDown)).isTrue();
      release.countDown();
      assertThat(forcedRan.await(5, TimeUnit.SECONDS)).isTrue();
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void maxSubmittedTaskCount_shouldBeQueuePlusMaxThreads() {
    var executor = newExecutor(2, 8, 500);
    try {
      assertThat(executor.getMaxSubmittedTaskCount()).isEqualTo(508);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void maxSubmittedTaskCount_shouldSaturateInsteadOfWrappingNegative() throws Exception {
    // queueCapacity + maxThreads overflowed int to a negative ceiling, and the over-cap
    // pre-check then rejected every submission.
    var executor = newExecutor(1, 2, Integer.MAX_VALUE - 1);
    try {
      assertThat(executor.getMaxSubmittedTaskCount()).isEqualTo(Integer.MAX_VALUE);
      CountDownLatch ran = new CountDownLatch(1);
      executor.execute(ran::countDown);
      assertThat(ran.await(5, TimeUnit.SECONDS)).as("a saturated ceiling must not reject").isTrue();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void constructor_shouldRejectNegativeQueueCapacity() {
    assertThatThrownBy(() -> newExecutor(1, 2, -1))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("queueCapacity");
  }

  @Test
  void callerRunsPolicy_onPoolInternalReject_shouldNotLeakSubmittedCount() {
    // Pins the accounting wrapper for NON-throwing rejection handlers: the pool itself
    // rejects (shutdown) and CallerRunsPolicy returns without throwing, so
    // super.execute() returns normally and afterExecute never fires. Without the
    // wrapper the submit-time increment would leak permanently, eventually wedging the
    // executor into permanent rejection despite a free queue.
    var executor = newExecutor(1, 2, 10, new ThreadPoolExecutor.CallerRunsPolicy());
    try {
      executor.shutdown();
      executor.execute(() -> {}); // pool-internal reject → handler returns → compensate
      assertThat(executor.getSubmittedTasksCount()).isZero();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void discardPolicy_onPoolInternalReject_shouldNotLeakSubmittedCount() {
    // Same compensation contract for a silently-dropping handler: the task is discarded
    // (never queued, never executed, afterExecute never fires), so the increment must
    // be rolled back by the accounting wrapper.
    var executor = newExecutor(1, 2, 10, new ThreadPoolExecutor.DiscardPolicy());
    try {
      executor.shutdown();
      executor.execute(() -> {});
      assertThat(executor.getSubmittedTasksCount()).isZero();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void callerRunsPolicy_overCapInlineRun_shouldRestoreCounterToPriorValue() throws Exception {
    // Over-cap rejection with a non-throwing handler: the handler runs the task inline
    // in the submitting thread and the counter must return to its prior (pre-submission)
    // value — the inline run never reaches afterExecute.
    var executor = newExecutor(1, 1, 1, new ThreadPoolExecutor.CallerRunsPolicy());
    var firstStarted = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var inlineRuns = new AtomicInteger(0);
    try {
      executor.execute(() -> {
        firstStarted.countDown();
        try {
          release.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      assertThat(firstStarted.await(5, TimeUnit.SECONDS)).isTrue();
      executor.execute(() -> {}); // queued — in-flight = 2 = cap (queue 1 + max 1)
      int before = executor.getSubmittedTasksCount();
      executor.execute(inlineRuns::incrementAndGet); // over cap → CallerRunsPolicy runs inline
      assertThat(inlineRuns.get()).isEqualTo(1);
      assertThat(executor.getSubmittedTasksCount()).isEqualTo(before);
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void queue_reattach_shouldThrowIllegalState() {
    // Locks in the single-use attach contract: silently re-attaching to another
    // executor would mix two executors' state.
    var executor = newExecutor(1, 2, 10);
    try {
      var queue = (ElasticTaskQueue) executor.getQueue();
      var other = newExecutor(1, 2, 10);
      try {
        assertThatThrownBy(() -> queue.attach(other)).isInstanceOf(IllegalStateException.class);
      } finally {
        other.shutdownNow();
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void rejectedHandlerThrowingError_shouldStillBalanceSubmittedCount() {
    // CallerRuns/discard handlers can throw an Error (OOM, StackOverflow,
    // AssertionError) from inside the rejection handler. The compensation must
    // be a finally, not catch(RuntimeException), or the slot leaks forever.
    var executor = newExecutor(1, 1, 1, (r, e) -> {
      throw new AssertionError("handler error");
    });
    try {
      executor.shutdown();
      assertThatThrownBy(() -> executor.execute(() -> {})).isInstanceOf(AssertionError.class);
      assertThat(executor.getSubmittedTasksCount()).isZero();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void taskDecoratorCapturesCallerContextAtSubmission() throws Exception {
    var executor = newExecutor(1, 1, 4);
    ThreadLocal<String> context = new ThreadLocal<>();
    executor.setTaskDecorator(task -> {
      String captured = context.get();
      return () -> {
        context.set(captured);
        try {
          task.run();
        } finally {
          context.remove();
        }
      };
    });
    try {
      CountDownLatch done = new CountDownLatch(1);
      AtomicReference<String> seen = new AtomicReference<>();
      context.set("trace-42");
      executor.execute(() -> {
        seen.set(context.get());
        done.countDown();
      });
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(seen.get()).isEqualTo("trace-42");
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void setMaximumPoolSize_shouldResizeAdmissionCeiling() {
    var executor = newExecutor(1, 2, 10);
    try {
      assertThat(executor.getMaxSubmittedTaskCount()).isEqualTo(12);
      executor.setMaximumPoolSize(4);
      assertThat(executor.getMaxSubmittedTaskCount()).isEqualTo(14);
    } finally {
      executor.shutdownNow();
    }
  }
}
