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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atMost;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link BroadcastBuffer} covering recording, flushing, cap enforcement, scheduling,
 * error isolation, send-executor handoff, immediate invalidations, shutdown drain, and concurrency.
 */
@ZetaContractTest
@SuppressWarnings({ "FutureReturnValueIgnored" })
class BroadcastBufferTest {

  private ScheduledExecutorService scheduler;
  private CacheSyncPublisher publisher;

  private final List<SyncEntry> sentRefreshes = Collections.synchronizedList(new ArrayList<>());

  @BeforeEach
  void setUp() {
    scheduler = Executors.newSingleThreadScheduledExecutor();
    publisher = mock(CacheSyncPublisher.class);
    sentRefreshes.clear();
    doAnswer(inv -> {
      sentRefreshes.addAll(inv.getArgument(0));
      return 0;
    })
      .when(publisher)
      .broadcastRefreshBatch(anyList());
  }

  @AfterEach
  void tearDown() {
    scheduler.shutdownNow();
  }

  private CountDownLatch installCountingPublisher(AtomicInteger sent, int target) {
    CountDownLatch latch = new CountDownLatch(1);
    doAnswer(inv -> {
      List<SyncEntry> batch = inv.getArgument(0);
      sentRefreshes.addAll(batch);
      if (sent.addAndGet(batch.size()) >= target) {
        latch.countDown();
      }
      return 0;
    })
      .when(publisher)
      .broadcastRefreshBatch(anyList());
    return latch;
  }

  private List<SyncEntry> captureRefreshes() {
    verify(publisher, times(1)).broadcastRefreshBatch(anyList());
    return sentRefreshes;
  }

  private List<SyncEntry> captureAllRefreshes() {
    verify(publisher, org.mockito.Mockito.atLeastOnce()).broadcastRefreshBatch(anyList());
    return sentRefreshes;
  }

  private static ScheduledExecutorService capturingScheduler(List<Runnable> tasks) {
    ScheduledExecutorService mocked = mock(ScheduledExecutorService.class);
    @SuppressWarnings("unchecked")
    ScheduledFuture<Object> armed = mock(ScheduledFuture.class);
    when(armed.isDone()).thenReturn(false);
    doAnswer(inv -> {
      tasks.add(inv.getArgument(0));
      return armed;
    })
      .when(mocked)
      .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    return mocked;
  }

  @Test
  void record_shouldMergeSameKey_andFlushDistinctKeys() {
    BroadcastBuffer buf = new BroadcastBuffer(scheduler, publisher, 5000L, null);
    buf.record("key", 1L, null);
    buf.record("key", 5L, null);
    buf.record("other", 2L, null);
    buf.flush();

    assertThat(captureRefreshes()).containsExactlyInAnyOrder(new SyncEntry("key", 5L), new SyncEntry("other", 2L));
    verifyNoMoreInteractions(publisher);
  }

  @Test
  void flush_chunkedSend_executorRejectsTail_shouldDeliverHeadAndCountDrops() {
    AtomicInteger submissions = new AtomicInteger();
    Executor failingTail = task -> {
      if (submissions.incrementAndGet() > 1) {
        throw new RejectedExecutionException("saturated");
      }
      task.run();
    };
    BroadcastBuffer buf = new BroadcastBuffer(scheduler, publisher, 5000L, failingTail);
    for (int i = 0; i < 1100; i++) {
      buf.record("k" + i, i, null);
    }
    buf.flush();

    assertThat(captureRefreshes()).hasSize(1024);
    assertThat(buf.saturationDrops()).isEqualTo(76L);
  }

  @Test
  void flush_withNoPublisherOrNoRecords_isSafeNoOp() {
    BroadcastBuffer noPub = new BroadcastBuffer(scheduler, null, 500L, null);
    noPub.record("key", 1L, null);
    assertThatCode(noPub::flush).doesNotThrowAnyException();

    BroadcastBuffer empty = new BroadcastBuffer(scheduler, publisher, 5000L, null);
    empty.flush();
    verifyNoInteractions(publisher);
  }

  @Test
  void record_whenReachingCap_expeditesFlushAndContinuesBufferingAfterward() throws Exception {
    AtomicInteger sent = new AtomicInteger();
    CountDownLatch allSent = installCountingPublisher(sent, BroadcastBuffer.MAX_PENDING_ENTRIES);
    BroadcastBuffer buf = new BroadcastBuffer(scheduler, publisher, 5000L, null);

    for (int i = 0; i < BroadcastBuffer.MAX_PENDING_ENTRIES; i++) {
      buf.record("key-" + i, i, null);
    }

    assertThat(allSent.await(10, TimeUnit.SECONDS)).as("full buffer flushes immediately").isTrue();
    assertThat(sent).hasValue(BroadcastBuffer.MAX_PENDING_ENTRIES);
    assertThat(buf.saturationDrops()).isZero();

    buf.record("post-forced", 1L, null);
    buf.flush();
    assertThat(captureAllRefreshes()).contains(new SyncEntry("post-forced", 1L));
    assertThat(buf.saturationDrops()).isZero();
  }

  @Test
  void record_whileBufferFull_dropsOnlyNewKeysAndMergesExisting() {
    ScheduledExecutorService stalled = mock(ScheduledExecutorService.class);
    BroadcastBuffer buf = new BroadcastBuffer(stalled, publisher, 5000L, null);

    for (int i = 0; i < BroadcastBuffer.MAX_PENDING_ENTRIES; i++) {
      buf.record("key-" + i, i, null);
    }
    verify(publisher, never()).broadcastRefreshBatch(anyList());

    buf.record("key-cap", 1L, null);
    assertThat(buf.saturationDrops()).isEqualTo(1L);

    buf.record("key-0", 2L, null);
    assertThat(buf.saturationDrops()).isEqualTo(1L);

    sentRefreshes.clear();
    buf.flush();
    assertThat(captureAllRefreshes()).hasSize(BroadcastBuffer.MAX_PENDING_ENTRIES);
  }

  @Test
  void record_shouldScheduleDelayedFlush() throws Exception {
    CountDownLatch latch = new CountDownLatch(1);
    doAnswer(inv -> {
      sentRefreshes.addAll(inv.getArgument(0));
      latch.countDown();
      return 0;
    })
      .when(publisher)
      .broadcastRefreshBatch(anyList());

    BroadcastBuffer buf = new BroadcastBuffer(scheduler, publisher, 50L, null);
    buf.record("auto-key", 1L, null);

    assertThat(latch.await(2, TimeUnit.SECONDS)).as("scheduled flush fires").isTrue();
    assertThat(captureRefreshes()).containsExactly(new SyncEntry("auto-key", 1L));
  }

  @Test
  void record_whileFlushPending_ridesOriginalSchedule() {
    List<Runnable> tasks = new ArrayList<>();
    ScheduledExecutorService manual = capturingScheduler(tasks);
    BroadcastBuffer buf = new BroadcastBuffer(manual, publisher, 400L, null);

    buf.record("first", 1L, null);
    buf.record("second", 2L, null);

    verify(manual, times(1)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    assertThat(tasks).hasSize(1);
    tasks.get(0).run();
    assertThat(captureRefreshes()).containsExactlyInAnyOrder(new SyncEntry("first", 1L), new SyncEntry("second", 2L));
    verifyNoMoreInteractions(publisher);
  }

  @Test
  void flush_whenPublisherThrowsOrReturnsFailures_isolatesAndCountsFailures() {
    doThrow(new RuntimeException("publisher failure")).when(publisher).broadcastRefreshBatch(anyList());

    BroadcastBuffer throwing = new BroadcastBuffer(scheduler, publisher, 5000L, null);
    throwing.record("bad-key", 1L, null);
    throwing.record("good-key", 2L, null);

    assertThatCode(throwing::flush).doesNotThrowAnyException();
    assertThat(throwing.sendFailures()).isEqualTo(2L);

    CacheSyncPublisher partial = mock(CacheSyncPublisher.class);
    when(partial.broadcastRefreshBatch(anyList())).thenReturn(2);
    BroadcastBuffer partialBuf = new BroadcastBuffer(scheduler, partial, 5000L, null);
    partialBuf.record("k1", 1L, null);
    partialBuf.record("k2", 2L, null);
    partialBuf.record("k3", 3L, null);
    partialBuf.flush();
    assertThat(partialBuf.sendFailures()).isEqualTo(2L);
  }

  @Test
  void flush_withSendExecutor_runsOffCallerThreadAndHandlesRejections() throws Exception {
    ExecutorService sendExecutor = Executors.newSingleThreadExecutor();
    try {
      AtomicReference<String> senderThread = new AtomicReference<>();
      doAnswer(inv -> {
        sentRefreshes.addAll(inv.getArgument(0));
        senderThread.set(Thread.currentThread().getName());
        return 0;
      })
        .when(publisher)
        .broadcastRefreshBatch(anyList());

      BroadcastBuffer buf = new BroadcastBuffer(scheduler, publisher, 5000L, sendExecutor);
      buf.record("key", 1L, null);
      buf.flush();

      sendExecutor.shutdown();
      assertThat(sendExecutor.awaitTermination(2, TimeUnit.SECONDS)).isTrue();
      assertThat(captureRefreshes()).containsExactly(new SyncEntry("key", 1L));
      assertThat(senderThread.get()).isNotNull().isNotEqualTo(Thread.currentThread().getName());
    } finally {
      sendExecutor.shutdownNow();
    }
  }

  @Test
  void flush_whenSendExecutorRejectsOrThrowsUnchecked_dropsBatchWithoutThrowing() {
    Executor rejecting = task -> {
      throw new RejectedExecutionException("saturated");
    };
    BroadcastBuffer rejected = new BroadcastBuffer(scheduler, publisher, 5000L, rejecting);
    rejected.record("key", 1L, null);
    assertThatCode(rejected::flush).doesNotThrowAnyException();
    assertThat(rejected.saturationDrops()).isEqualTo(1L);

    Executor hostile = task -> {
      throw new IllegalStateException("shutting down");
    };
    BroadcastBuffer thrown = new BroadcastBuffer(scheduler, publisher, 5000L, hostile);
    thrown.record("key", 1L, null);
    assertThatCode(thrown::flush).doesNotThrowAnyException();
    assertThat(thrown.saturationDrops()).isEqualTo(1L);
    verifyNoInteractions(publisher);
  }

  @Test
  void flush_whenSendExecutorRejectsOnce_dropsFailedBatchAndDeliversNext() throws Exception {
    AtomicInteger attempts = new AtomicInteger();
    ExecutorService sendExecutor = Executors.newSingleThreadExecutor();
    try {
      CountDownLatch sent = new CountDownLatch(1);
      doAnswer(inv -> {
        sentRefreshes.addAll(inv.getArgument(0));
        sent.countDown();
        return 0;
      })
        .when(publisher)
        .broadcastRefreshBatch(anyList());

      Executor flaky = task -> {
        if (attempts.getAndIncrement() == 0) {
          throw new RejectedExecutionException("saturated");
        }
        sendExecutor.execute(task);
      };
      BroadcastBuffer buf = new BroadcastBuffer(scheduler, publisher, 5000L, flaky);
      buf.record("key1", 1L, null);
      buf.flush();
      buf.record("key2", 2L, null);
      buf.flush();

      assertThat(sent.await(2, TimeUnit.SECONDS)).isTrue();
      assertThat(captureRefreshes()).containsExactly(new SyncEntry("key2", 2L));
      verifyNoMoreInteractions(publisher);
    } finally {
      sendExecutor.shutdownNow();
    }
  }

  @Test
  void record_whenScheduleRejected_flushesSynchronously() {
    ScheduledExecutorService rejecting = mock(ScheduledExecutorService.class);
    when(rejecting.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenThrow(
      new RejectedExecutionException("saturated")
    );

    BroadcastBuffer buf = new BroadcastBuffer(rejecting, publisher, 5000L, null);
    buf.record("key1", 1L, null);

    assertThat(captureRefreshes()).containsExactly(new SyncEntry("key1", 1L));
  }

  @Test
  void record_whenCapExceeded_keepsSchedulingBounded() {
    ScheduledExecutorService mocked = mock(ScheduledExecutorService.class);
    @SuppressWarnings("unchecked")
    ScheduledFuture<Object> armed = mock(ScheduledFuture.class);
    doReturn(armed).when(mocked).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    when(armed.isDone()).thenReturn(false);
    when(armed.getDelay(any(TimeUnit.class))).thenReturn(0L);

    BroadcastBuffer buf = new BroadcastBuffer(mocked, publisher, 5000L, null);
    for (int i = 0; i < BroadcastBuffer.MAX_PENDING_ENTRIES + 50; i++) {
      buf.record("key-" + i, i, null);
    }

    verify(mocked, never()).execute(any(Runnable.class));
    verify(mocked, atMost(3)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
  }

  @Test
  void flush_concurrentRecordAndMultiThreadAccess_losesNoDistinctKeys() throws Exception {
    AtomicInteger flushCount = new AtomicInteger();
    doAnswer(inv -> {
      List<SyncEntry> batch = inv.getArgument(0);
      sentRefreshes.addAll(batch);
      flushCount.addAndGet(batch.size());
      return 0;
    })
      .when(publisher)
      .broadcastRefreshBatch(anyList());

    BroadcastBuffer single = new BroadcastBuffer(scheduler, publisher, 5000L, null);
    single.record("pre-flush", 1L, null);
    single.flush();
    single.record("post-flush", 2L, null);
    single.flush();
    assertThat(captureAllRefreshes()).containsExactly(new SyncEntry("pre-flush", 1L), new SyncEntry("post-flush", 2L));

    flushCount.set(0);
    BroadcastBuffer concurrent = new BroadcastBuffer(scheduler, publisher, 5000L, null);
    int threads = 4;
    int perThread = 100;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (int i = 0; i < threads; i++) {
        int id = i;
        pool.submit(() -> {
          for (int j = 0; j < perThread; j++) {
            concurrent.record("key-" + id + "-" + j, j, null);
          }
        });
      }
      pool.shutdown();
      assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    } finally {
      pool.shutdownNow();
    }

    concurrent.flush();
    assertThat(flushCount).hasValue(threads * perThread);
  }

  @Test
  void broadcastInvalidateFamily_dispatchesImmediatelyAndFallsBackToCallerOnRejection() throws Exception {
    ExecutorService sendExecutor = Executors.newSingleThreadExecutor();
    try {
      BroadcastBuffer asyncBuf = new BroadcastBuffer(scheduler, publisher, 5000L, sendExecutor);
      CountDownLatch latch = new CountDownLatch(1);
      doAnswer(inv -> {
        latch.countDown();
        return true;
      })
        .when(publisher)
        .broadcastInvalidate("key5", 1L);

      asyncBuf.invalidate("key5", 1L);
      assertThat(latch.await(2, TimeUnit.SECONDS)).isTrue();
      verify(publisher).broadcastInvalidate("key5", 1L);
    } finally {
      sendExecutor.shutdownNow();
    }

    BroadcastBuffer inlineBuf = new BroadcastBuffer(scheduler, publisher, 5000L, null);
    inlineBuf.invalidate("key5b", 1L);
    verify(publisher, timeout(1000)).broadcastInvalidate("key5b", 1L);

    List<SyncEntry> entries = List.of(new SyncEntry("a", 1L), new SyncEntry("b", 2L));
    inlineBuf.invalidateBatch(entries);
    verify(publisher).broadcastInvalidateBatch(entries);
    inlineBuf.invalidateAll(9L);
    verify(publisher).broadcastInvalidateAll(9L);

    BroadcastBuffer noPub = new BroadcastBuffer(scheduler, null, 5000L, null);
    assertThatCode(() -> noPub.invalidate("key6", 2L)).doesNotThrowAnyException();

    Executor rejecting = command -> {
      throw new RejectedExecutionException("saturated");
    };
    when(publisher.broadcastInvalidate("key7", 3L)).thenReturn(true);
    BroadcastBuffer fallback = new BroadcastBuffer(scheduler, publisher, 5000L, rejecting);
    fallback.invalidate("key7", 3L);
    verify(publisher).broadcastInvalidate("key7", 3L);
    assertThat(fallback.invalidatesDropped()).isZero();

    long droppedBefore = inlineBuf.invalidatesDropped();
    when(publisher.broadcastInvalidate("key8", 4L)).thenReturn(false);
    inlineBuf.invalidate("key8", 4L);
    assertThat(inlineBuf.invalidatesDropped() - droppedBefore).isEqualTo(1L);
  }

  @Test
  void invalidate_asyncMicroBatchesMultipleKeysAndDrainsOnDestroy() {
    List<Runnable> pending = new ArrayList<>();
    Executor manual = pending::add;
    List<SyncEntry> sentInvalidates = new ArrayList<>();
    doAnswer(inv -> {
      sentInvalidates.addAll(inv.getArgument(0));
      return true;
    })
      .when(publisher)
      .broadcastInvalidateBatch(anyList());
    BroadcastBuffer buf = new BroadcastBuffer(scheduler, publisher, 5000L, manual);

    buf.invalidate("k1", 1L);
    buf.invalidate("k1", 3L);
    buf.invalidate("k2", 2L);
    assertThat(pending).hasSize(1);
    pending.remove(0).run();

    verify(publisher).broadcastInvalidateBatch(anyList());
    assertThat(sentInvalidates).containsExactlyInAnyOrder(new SyncEntry("k1", 3L), new SyncEntry("k2", 2L));

    buf.invalidate("k3", 4L);
    buf.destroy();
    verify(publisher).broadcastInvalidate("k3", 4L);
  }

  @Test
  void invalidate_sustainedRejectionWithConcurrentWritesDrainsIteratively() {
    int iterations = 1_500;
    Executor rejecting = command -> {
      throw new RejectedExecutionException("saturated");
    };
    AtomicInteger minDepth = new AtomicInteger(Integer.MAX_VALUE);
    AtomicInteger maxDepth = new AtomicInteger();
    AtomicInteger published = new AtomicInteger();
    AtomicReference<BroadcastBuffer> bufferRef = new AtomicReference<>();
    doAnswer(inv -> {
      String key = inv.getArgument(0);
      long version = inv.getArgument(1);
      int depth = Thread.currentThread().getStackTrace().length;
      minDepth.accumulateAndGet(depth, Math::min);
      maxDepth.accumulateAndGet(depth, Math::max);
      int seq = published.incrementAndGet();
      if (seq < iterations) {
        // Re-enter via invalidation enqueueing while the rejected drain is active.
        bufferRef.get().invalidate("k-" + seq, version + 1L);
      }
      return true;
    })
      .when(publisher)
      .broadcastInvalidate(any(), anyLong());
    doAnswer(inv -> {
      List<SyncEntry> batch = inv.getArgument(0);
      int depth = Thread.currentThread().getStackTrace().length;
      minDepth.accumulateAndGet(depth, Math::min);
      maxDepth.accumulateAndGet(depth, Math::max);
      int seq = published.addAndGet(batch.size());
      if (seq < iterations) {
        bufferRef.get().invalidate("k-" + seq, seq + 1L);
      }
      return true;
    })
      .when(publisher)
      .broadcastInvalidateBatch(anyList());

    BroadcastBuffer buf = new BroadcastBuffer(scheduler, publisher, 5000L, rejecting);
    bufferRef.set(buf);
    buf.invalidate("k-0", 1L);

    assertThat(published.get()).isEqualTo(iterations);
    // Iterative draining re-enters every publish at the same stack depth. A recursive drain grows
    // the stack on each re-entrant invalidation; comparing the range stays independent of how deep
    // the surrounding test harness itself is (for example under PIT instrumentation).
    assertThat(maxDepth.get() - minDepth.get())
      .as("re-entrant invalidation must drain iteratively at a constant stack depth")
      .isLessThan(32);
  }

  @Test
  void destroy_drainsPendingSynchronouslyEvenWithExecutor() {
    Executor neverRuns = command -> {};
    BroadcastBuffer buf = new BroadcastBuffer(scheduler, publisher, 5000L, neverRuns);
    buf.record("key13", 9L, null);

    buf.destroy();

    assertThat(captureRefreshes()).containsExactly(new SyncEntry("key13", 9L));
  }
}
