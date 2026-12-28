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
package io.github.hyshmily.zeta.worker.dispatch.connection;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Fault recovery, boundary, and concurrent monotonicity contracts for {@link WorkerEpochStore}. */
@ZetaContractTest
class WorkerEpochStoreFaultTest {

  private static long readLong(Path path) throws Exception {
    return ByteBuffer.wrap(Files.readAllBytes(path)).getLong();
  }

  private static void writeLong(Path path, long value) throws Exception {
    Files.write(path, ByteBuffer.allocate(Long.BYTES).putLong(value).array());
  }

  @Test
  void selfHealsTruncatedAndOversizedEpochFiles(@TempDir Path dir) throws Exception {
    int[] corruptSizes = { 0, 1, 4, 7, 9, 16 };

    for (int size : corruptSizes) {
      Path path = dir.resolve("epoch-" + size);
      Files.write(path, new byte[size]);
      long before = System.currentTimeMillis() * 1_000L;
      long minted = WorkerEpochStore.initEpoch("worker-" + size, path);
      long after = System.currentTimeMillis() * 1_000L;

      assertThat(minted).as("corrupt size %d", size).isBetween(before, after);
      assertThat(Files.size(path)).isEqualTo(Long.BYTES);
      assertThat(readLong(path)).isEqualTo(minted);
    }
  }

  @Test
  void advancesPastAStoredEpochThatDominatesTheWallClock(@TempDir Path dir) throws Exception {
    Path path = dir.resolve("epoch-rollback");
    long ahead = (System.currentTimeMillis() + 60_000L) * 1_000L;
    writeLong(path, ahead);

    long next = WorkerEpochStore.initEpoch("worker-1", path);

    assertThat(next).isEqualTo(ahead + 1L);
    assertThat(readLong(path)).isEqualTo(ahead + 1L);
  }

  @Test
  void saturatesAtLongMaxValueInsteadOfWrapping(@TempDir Path dir) throws Exception {
    Path path = dir.resolve("epoch-max");
    writeLong(path, Long.MAX_VALUE);

    long next = WorkerEpochStore.initEpoch("worker-1", path);

    assertThat(next).isEqualTo(Long.MAX_VALUE);
    assertThat(readLong(path)).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void fallsBackToWallClockWithSubMillisecondJitterWhenTheFileIsUnusable(@TempDir Path dir) throws Exception {
    Path blockingFile = dir.resolve("not-a-dir");
    Files.writeString(blockingFile, "x");
    long before = System.currentTimeMillis() * 1_000L;
    long dirFailure = WorkerEpochStore.initEpoch("worker-1", blockingFile.resolve("epoch"));
    long after = System.currentTimeMillis() * 1_000L;
    assertThat(dirFailure).isBetween(before, after + 999L);

    Path targetDir = dir.resolve("epoch-dir");
    Files.createDirectory(targetDir);
    Files.writeString(targetDir.resolve("child"), "occupied");
    long writeBefore = System.currentTimeMillis() * 1_000L;
    long writeFailure = WorkerEpochStore.initEpoch("worker-1", targetDir);
    long writeAfter = System.currentTimeMillis() * 1_000L;
    assertThat(writeFailure).isBetween(writeBefore, writeAfter + 999L);
  }

  @Test
  void producesStrictlyUniqueMonotonicEpochsUnderConcurrentContention(@TempDir Path dir) throws Exception {
    Path path = dir.resolve("epoch-contended");
    int threads = 6;
    int perThread = 4;
    int total = threads * perThread;
    Set<Long> minted = ConcurrentHashMap.newKeySet();
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    long before = System.currentTimeMillis() * 1_000L;
    try {
      List<Future<?>> futures = new ArrayList<>(threads);
      for (int t = 0; t < threads; t++) {
        futures.add(
          pool.submit(() -> {
            try {
              start.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              return;
            }
            for (int i = 0; i < perThread; i++) {
              minted.add(WorkerEpochStore.initEpoch("worker-contended", path));
            }
          })
        );
      }
      start.countDown();
      for (Future<?> future : futures) {
        future.get(10, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(5, TimeUnit.SECONDS);
    }

    assertThat(minted).hasSize(total);
    assertThat(minted).allMatch(epoch -> epoch >= before);
    long max = minted.stream().mapToLong(Long::longValue).max().orElseThrow();
    assertThat(readLong(path)).isEqualTo(max);
    try (Stream<Path> files = Files.list(dir)) {
      assertThat(files.map(file -> file.getFileName().toString()).toList()).containsExactlyInAnyOrder(
        "epoch-contended",
        "epoch-contended.lock"
      );
    }
  }
}
