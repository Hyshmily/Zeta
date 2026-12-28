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

import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import io.github.hyshmily.zeta.worker.dispatch.WorkerBroadcaster;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Submit-path throughput of {@link DecisionDispatcher} for HOT and COOL decisions backed by a no-op
 * transport sink.
 *
 * <pre>
 *   java -jar benchmark/target/benchmarks.jar DecisionDispatcherSubmitBenchmark
 * </pre>
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Benchmark)
public class DecisionDispatcherSubmitBenchmark {

  private static final int KEY_SPACE = 64;
  private static final int QUEUE_CAPACITY = 65_536;
  private static final int SEND_RATE = 1_000_000;
  private static final int SEND_BURST = 10_000;
  private static final long MAX_AGE_MS = 10_000L;
  private static final long MAX_ACCEPTED_ENTRIES = 100_000L;
  private static final AtomicInteger THREAD_IDS = new AtomicInteger();

  private DecisionDispatcher dispatcher;

  /** Disjoint per-thread keys and monotonic version counter avoiding cross-thread id contention. */
  @State(Scope.Thread)
  public static class Cursor {

    final String[] keys = new String[KEY_SPACE];
    long version;
    int index;

    @Setup(Level.Trial)
    public void setup() {
      int id = THREAD_IDS.incrementAndGet();
      for (int i = 0; i < KEY_SPACE; i++) {
        keys[i] = "bench:disp:" + id + ":" + i;
      }
      version = 0L;
      index = 0;
    }

    String nextKey() {
      if (++index >= KEY_SPACE) {
        index = 0;
      }
      return keys[index];
    }

    long nextVersion() {
      return ++version;
    }
  }

  @Setup(Level.Trial)
  public void setup() {
    TimeSource.start();
    WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(null);
    WorkerIdentity identity = new WorkerIdentity("worker-bench", 1L);
    WorkerBroadcaster broadcaster = new WorkerBroadcaster(
      frame -> 1,
      identity,
      "bench-app",
      metrics,
      MAX_AGE_MS,
      MAX_ACCEPTED_ENTRIES
    );
    dispatcher = new DecisionDispatcher(
      QUEUE_CAPACITY,
      QUEUE_CAPACITY,
      SEND_RATE,
      SEND_RATE,
      SEND_BURST,
      SEND_BURST,
      MAX_AGE_MS,
      broadcaster,
      metrics,
      DecisionDispatcher.Rollback.NOOP,
      DecisionDispatcher.Probe.ALWAYS
    );
    dispatcher.start();
  }

  @TearDown(Level.Trial)
  public void tearDown() {
    dispatcher.shutdown();
  }

  @Benchmark
  public void submitHot_singleThread(Cursor cursor) {
    dispatcher.submit(ZetaDecision.hot(cursor.nextKey(), cursor.nextVersion()));
  }

  @Benchmark
  @Threads(8)
  public void submitHot_8threads(Cursor cursor) {
    dispatcher.submit(ZetaDecision.hot(cursor.nextKey(), cursor.nextVersion()));
  }

  @Benchmark
  public void submitCool_singleThread(Cursor cursor) {
    dispatcher.submit(ZetaDecision.cool(cursor.nextKey(), cursor.nextVersion()));
  }

  @Benchmark
  @Threads(8)
  public void submitCool_8threads(Cursor cursor) {
    dispatcher.submit(ZetaDecision.cool(cursor.nextKey(), cursor.nextVersion()));
  }
}
