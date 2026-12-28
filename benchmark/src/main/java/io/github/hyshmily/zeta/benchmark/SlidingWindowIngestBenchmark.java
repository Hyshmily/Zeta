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
package io.github.hyshmily.zeta.benchmark;

import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Ingest cost of {@link SlidingWindowDetector} across single-slot windows and inflated multi-slice
 * rings.
 *
 * <pre>
 *   java -jar benchmark/target/benchmarks.jar SlidingWindowIngestBenchmark
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Benchmark)
public class SlidingWindowIngestBenchmark {

  private static final int WINDOW_SLICES = 16;
  private static final int SLICE_MASK = WINDOW_SLICES - 1;
  private static final long WINDOW_MS = 1_024L;
  private static final long BASE_SLICE = 1_000L;

  @Param({ "64", "1024" })
  int keySpace;

  private SlidingWindowDetector singleSlotDetector;
  private SlidingWindowDetector multiSliceDetector;
  private SlidingWindowDetector ungatedFloodDetector;
  private SlidingWindowDetector oneHitFloodDetector;
  private SlidingWindowDetector countingFloodDetector;
  private String[] keys;
  private String[] floodKeys;

  private static final int FLOOD_KEY_SPACE = 65_536;
  private static final int FLOOD_MASK = FLOOD_KEY_SPACE - 1;

  /** Per-thread key and slice cursors so concurrent threads avoid sharing mutable indices. */
  @State(Scope.Thread)
  public static class Cursor {

    long floodSlice = BASE_SLICE;
    int sliceOffset;
    int floodIndex;
    int keyIndex;

    int nextKey(int size) {
      if (++keyIndex >= size) {
        keyIndex = 0;
      }
      return keyIndex;
    }

    int nextFloodKey() {
      int next = (floodIndex + 1) & FLOOD_MASK;
      if (next == 0) {
        floodSlice += WINDOW_SLICES * 2L;
      }
      floodIndex = next;
      return next;
    }

    long nextSlice() {
      sliceOffset = (sliceOffset + 1) & SLICE_MASK;
      return BASE_SLICE + sliceOffset;
    }
  }

  @Setup(Level.Trial)
  public void setup() {
    WindowGeometry geometry = WindowGeometry.of(WINDOW_MS, WINDOW_SLICES);
    long capacity = keySpace * 2L;
    singleSlotDetector = new SlidingWindowDetector(geometry, capacity, 0);
    multiSliceDetector = new SlidingWindowDetector(geometry, capacity, 0);
    ungatedFloodDetector = new SlidingWindowDetector(geometry, 200_000L, 0);
    oneHitFloodDetector = new SlidingWindowDetector(geometry, 200_000L, 1);
    countingFloodDetector = new SlidingWindowDetector(geometry, 200_000L, 8);
    keys = new String[keySpace];
    for (int i = 0; i < keySpace; i++) {
      String key = "bench:win:" + i;
      keys[i] = key;
      singleSlotDetector.addCountAtSlice(key, 1L, BASE_SLICE);
      multiSliceDetector.addCountAtSlice(key, 1L, BASE_SLICE);
      multiSliceDetector.addCountAtSlice(key, 1L, BASE_SLICE + 1L);
    }
    floodKeys = new String[FLOOD_KEY_SPACE];
    for (int i = 0; i < FLOOD_KEY_SPACE; i++) {
      floodKeys[i] = "bench:flood:" + i;
    }
  }

  @Benchmark
  public long singleSlot_add_singleThread(Cursor cursor) {
    return singleSlotDetector.addCountAtSlice(keys[cursor.nextKey(keySpace)], 1L, BASE_SLICE);
  }

  @Benchmark
  @Threads(8)
  public long singleSlot_add_8threads(Cursor cursor) {
    return singleSlotDetector.addCountAtSlice(keys[cursor.nextKey(keySpace)], 1L, BASE_SLICE);
  }

  @Benchmark
  public void singleSlot_record_singleThread(Cursor cursor) {
    singleSlotDetector.recordCountAtSlice(keys[cursor.nextKey(keySpace)], 1L, BASE_SLICE);
  }

  @Benchmark
  public long multiSlice_add_singleThread(Cursor cursor) {
    return multiSliceDetector.addCountAtSlice(keys[cursor.nextKey(keySpace)], 1L, cursor.nextSlice());
  }

  @Benchmark
  @Threads(8)
  public long multiSlice_add_8threads(Cursor cursor) {
    return multiSliceDetector.addCountAtSlice(keys[cursor.nextKey(keySpace)], 1L, cursor.nextSlice());
  }

  @Benchmark
  public void multiSlice_record_singleThread(Cursor cursor) {
    multiSliceDetector.recordCountAtSlice(keys[cursor.nextKey(keySpace)], 1L, cursor.nextSlice());
  }

  @Benchmark
  public long flood2Hit_ungated(Cursor cursor) {
    int idx = cursor.nextFloodKey();
    return ungatedFloodDetector.addCountAtSlice(floodKeys[idx], 2L, cursor.floodSlice);
  }

  @Benchmark
  public long flood2Hit_threshold1(Cursor cursor) {
    int idx = cursor.nextFloodKey();
    return oneHitFloodDetector.addCountAtSlice(floodKeys[idx], 2L, cursor.floodSlice);
  }

  @Benchmark
  public long flood2Hit_threshold8(Cursor cursor) {
    int idx = cursor.nextFloodKey();
    return countingFloodDetector.addCountAtSlice(floodKeys[idx], 2L, cursor.floodSlice);
  }

  @Benchmark
  public long flood4Hit_ungated(Cursor cursor) {
    int idx = cursor.nextFloodKey();
    return ungatedFloodDetector.addCountAtSlice(floodKeys[idx], 4L, cursor.floodSlice);
  }

  @Benchmark
  public long flood4Hit_threshold1(Cursor cursor) {
    int idx = cursor.nextFloodKey();
    return oneHitFloodDetector.addCountAtSlice(floodKeys[idx], 4L, cursor.floodSlice);
  }

  @Benchmark
  public long flood4Hit_threshold8(Cursor cursor) {
    int idx = cursor.nextFloodKey();
    return countingFloodDetector.addCountAtSlice(floodKeys[idx], 4L, cursor.floodSlice);
  }
}
