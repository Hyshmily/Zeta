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
package io.github.hyshmily.zeta.counter;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.Delayed;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/** Shared test helpers for deterministic {@link WaveCounter} suites. */
public final class WaveCounters {

  private static final long QUIESCENCE_STEP_NANOS = 2_000_000L;

  private WaveCounters() {}

  /** Drives one deterministic delivery tide on {@code counter}. */
  public static void tide(WaveCounter counter) {
    counter.tide();
  }

  /** Returns a monotonic clock supplier that advances past quiescence on every read. */
  static LongSupplier advancingNanos(long startNanos) {
    AtomicLong clock = new AtomicLong(startNanos);
    return () -> clock.addAndGet(QUIESCENCE_STEP_NANOS);
  }

  static WaveCounter newCounter(WaveCounter.BatchConsumer consumer, long startNanos) {
    return new WaveCounter(
      consumer,
      0,
      new RecordingScheduler(),
      WaveCounter.DEFAULT_DELIVER_INTERVAL_MS,
      advancingNanos(startNanos)
    );
  }

  static void assertSweptOnce(long expected, long actual) {
    assertThat(actual).isBetween(expected - 1L, expected);
  }

  static long mergedTotal(List<Map<String, Long>> batches) {
    synchronized (batches) {
      return batches
        .stream()
        .flatMap(m -> m.values().stream())
        .mapToLong(Long::longValue)
        .sum();
    }
  }

  static Map<String, Long> mergedMap(List<Map<String, Long>> batches) {
    Map<String, Long> merged = new HashMap<>();
    synchronized (batches) {
      for (Map<String, Long> batch : batches) {
        for (Map.Entry<String, Long> entry : batch.entrySet()) {
          merged.merge(entry.getKey(), entry.getValue(), Long::sum);
        }
      }
    }
    return merged;
  }

  static void countKeys(WaveCounter counter, String prefix, int count, long delta) {
    for (int i = 0; i < count; i++) {
      counter.count(prefix + i, delta);
    }
  }

  static int[] beaconRooms(WaveCounter counter, String key) {
    int h = WaveCounter.mixHash(key.hashCode());
    return new int[] { h & counter.beaconMask, WaveCounter.rehash(h) & counter.beaconMask };
  }

  static void markHot(WaveCounter counter, String key) {
    int[] rooms = beaconRooms(counter, key);
    counter.beacon[rooms[0] >>> 4] |= 2L << ((rooms[0] & 15) << 2);
    counter.beacon[rooms[1] >>> 4] |= 2L << (((rooms[1] & 15) << 2) + 2);
  }

  static void setRole(WaveCounter counter, int bit, int offset, int value) {
    int idx = bit >>> 4;
    int shift = ((bit & 15) << 2) + offset;
    counter.beacon[idx] = (counter.beacon[idx] & ~(0x3L << shift)) | ((long) value << shift);
  }

  static int getRole(WaveCounter counter, int bit, int offset) {
    return (int) ((counter.beacon[bit >>> 4] >>> (((bit & 15) << 2) + offset)) & 0x3);
  }

  static boolean isBeaconMember(WaveCounter counter, String key) {
    int[] rooms = beaconRooms(counter, key);
    int count = (int) ((counter.beacon[rooms[0] >>> 4] >>> ((rooms[0] & 15) << 2)) & 0x3);
    return count != 0 && ((counter.beacon[rooms[1] >>> 4] >>> (((rooms[1] & 15) << 2) + 2)) & 0x3) >= 1;
  }

  static boolean wasPromoted(WaveCounter counter, String key) {
    int bit2 = WaveCounter.rehash(WaveCounter.mixHash(key.hashCode())) & counter.beaconMask;
    return ((counter.beacon[bit2 >>> 4] >>> (((bit2 & 15) << 2) + 2)) & 0x3) >= 1;
  }

  static int activeBeaconSize(WaveCounter counter) {
    int active = 0;
    for (long word : counter.beacon) {
      if (word == 0L) {
        continue;
      }
      for (int r = 0; r < 16; r++) {
        if (((word >>> (r << 2)) & 0x3) != 0) {
          active++;
        }
      }
    }
    return active;
  }

  static WaveCounter.PromotionPass runPass(WaveCounter counter, Map<String, Long> counts, int floor, long windowMs) {
    WaveCounter.PromotionPass pass = new WaveCounter.PromotionPass();
    pass.floor = floor;
    pass.threshold = floor;
    TideSnapshot snapshot = toSnapshot(counts, windowMs);
    counter.sweepHistogram(snapshot, pass, windowMs);
    counter.estimateBoundary(pass);
    counter.selectBoundary(pass, snapshot, windowMs);
    return pass;
  }

  static Map<String, Long> flatSnapshot(int keys, long count) {
    Map<String, Long> map = new HashMap<>(keys * 2);
    for (int i = 0; i < keys; i++) {
      map.put("k" + i, count);
    }
    return map;
  }

  static TideSnapshot toSnapshot(Map<String, Long> counts, long windowMs) {
    int size = 0;
    long sum = 0L;
    long[] values = new long[counts.size()];
    String[] keys = new String[counts.size()];
    for (Map.Entry<String, Long> entry : counts.entrySet()) {
      keys[size] = entry.getKey();
      values[size] = entry.getValue();
      if (values[size] > 0L) {
        sum += values[size];
      }
      size++;
    }
    return new TideSnapshot(keys, values, size, sum, windowMs);
  }

  /** Records one-shot schedule requests without executing them. */
  static final class RecordingScheduler extends AbstractExecutorService implements ScheduledExecutorService {

    final List<Long> delaysMillis = new ArrayList<>();
    final List<Runnable> commands = new ArrayList<>();

    @Override
    public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
      delaysMillis.add(unit.toMillis(delay));
      commands.add(command);
      return new PendingScheduledFuture();
    }

    @Override
    public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
      throw new UnsupportedOperationException();
    }

    @Override
    public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay, long period, TimeUnit unit) {
      throw new UnsupportedOperationException();
    }

    @Override
    public ScheduledFuture<?> scheduleWithFixedDelay(Runnable command, long initialDelay, long delay, TimeUnit unit) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void execute(Runnable command) {}

    @Override
    public void shutdown() {}

    @Override
    public List<Runnable> shutdownNow() {
      return List.of();
    }

    @Override
    public boolean isShutdown() {
      return false;
    }

    @Override
    public boolean isTerminated() {
      return true;
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) {
      return true;
    }
  }

  /** A scheduled task that remains pending until cancelled. */
  static final class PendingScheduledFuture implements ScheduledFuture<Object> {

    private volatile boolean cancelled;

    @Override
    public long getDelay(TimeUnit unit) {
      return 0L;
    }

    @Override
    public int compareTo(Delayed other) {
      return 0;
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      cancelled = true;
      return true;
    }

    @Override
    public boolean isCancelled() {
      return cancelled;
    }

    @Override
    public boolean isDone() {
      return false;
    }

    @Override
    public Object get() {
      return null;
    }

    @Override
    public Object get(long timeout, TimeUnit unit) {
      return null;
    }
  }
}
