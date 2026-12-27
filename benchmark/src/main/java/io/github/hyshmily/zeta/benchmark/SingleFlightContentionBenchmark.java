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

import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoaderOutcome;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Leader/follower deduplication cost of {@link SingleFlight#load} under inline and async execution
 * with contended key spaces.
 *
 * <pre>
 *   java -jar benchmark/target/benchmarks.jar SingleFlightContentionBenchmark
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Benchmark)
public class SingleFlightContentionBenchmark {

  private static final int MAX_SIZE = 1_024;
  private static final long TTL_MILLIS = 10_000L;
  private static final long TIMEOUT_MILLIS = 5_000L;
  private static final int LOADER_THREADS = 8;
  private static final int SETTLEMENT_THREADS = 2;
  private static final long READER_WORK_TOKENS = 64L;
  private static final String VALUE = "bench-value";
  private static final Consumer<String> NOOP_COMMIT = value -> {};
  private static final Supplier<String> READER = () -> {
    Blackhole.consumeCPU(READER_WORK_TOKENS);
    return VALUE;
  };

  @Param({ "1", "8" })
  int keySpace;

  private ExecutorService settlementExecutor;
  private ExecutorService loaderExecutor;
  private CircuitBreakerRegistry breakers;
  private SingleFlight flight;
  private String[] keys;

  /** Per-thread key cursor so threads advance across keys without sharing an index. */
  @State(Scope.Thread)
  public static class Cursor {

    int index;

    int next(int size) {
      if (++index >= size) {
        index = 0;
      }
      return index;
    }
  }

  @Setup(Level.Trial)
  public void setup() {
    breakers = new CircuitBreakerRegistry(new ZetaCircuitBreakerProperties(), 64, null);
    loaderExecutor = Executors.newFixedThreadPool(LOADER_THREADS, new ZetaThreadFactory("bench-sf-load"));
    settlementExecutor = Executors.newFixedThreadPool(SETTLEMENT_THREADS, new ZetaThreadFactory("bench-sf-settle"));
    flight = new SingleFlight(MAX_SIZE, TTL_MILLIS, TIMEOUT_MILLIS, loaderExecutor, settlementExecutor, breakers);
    keys = new String[keySpace];
    for (int i = 0; i < keySpace; i++) {
      keys[i] = "bench:sf:" + i;
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() {
    flight.close();
    breakers.close();
    loaderExecutor.shutdownNow();
    settlementExecutor.shutdownNow();
    boolean loaderStopped = awaitTermination(loaderExecutor);
    boolean settlementStopped = awaitTermination(settlementExecutor);
    if (!loaderStopped || !settlementStopped) {
      throw new IllegalStateException(
        "Benchmark executor(s) did not terminate within 5s (loaderStopped=" +
          loaderStopped +
          ", settlementStopped=" +
          settlementStopped +
          ")"
      );
    }
  }

  @Benchmark
  public LoaderOutcome<String> load_uncontended_inline(Cursor cursor) {
    return flight.load(keys[cursor.next(keySpace)], READER, true, NOOP_COMMIT);
  }

  @Benchmark
  @Threads(8)
  public LoaderOutcome<String> load_contended_inline(Cursor cursor) {
    return flight.load(keys[cursor.next(keySpace)], READER, true, NOOP_COMMIT);
  }

  @Benchmark
  @Threads(8)
  public LoaderOutcome<String> load_contended_async(Cursor cursor) {
    return flight.load(keys[cursor.next(keySpace)], READER, false, NOOP_COMMIT);
  }

  private static boolean awaitTermination(ExecutorService executor) {
    try {
      return executor.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return true;
    }
  }
}
