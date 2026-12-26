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

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaDetectorProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaLoadProperties;
import io.github.hyshmily.zeta.cache.AccessCounter;
import io.github.hyshmily.zeta.cache.BroadcastBuffer;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.counter.TideSnapshot;
import io.github.hyshmily.zeta.counter.WaveCounter;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeper;
import io.github.hyshmily.zeta.reporting.DefaultKeyReporter;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Method;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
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
import org.openjdk.jmh.annotations.Warmup;

/**
 * Allocation profile for App-side steady-state paths: idle and active {@link WaveCounter} tides,
 * single-worker {@link DefaultKeyReporter#publishBatch}, and {@link HotKeyCache#put}.
 *
 * <pre>
 *   java -jar benchmark/target/benchmarks.jar AppSteadyStateAllocBenchmark -prof gc
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Benchmark)
public class AppSteadyStateAllocBenchmark {

  private static final int BATCH_KEYS = 256;

  private ScheduledExecutorService scheduler;
  private DefaultKeyReporter reporter;
  private WaveCounter idleCounter;
  private TideSnapshot activeBatch;
  private HotKeyCache cache;
  private MethodHandle tideHandle;
  private int keyIndex;

  @Setup(Level.Trial)
  public void setup() {
    scheduler = Executors.newSingleThreadScheduledExecutor();
    idleCounter = new WaveCounter(snapshot -> {});
    try {
      Method tideMethod = WaveCounter.class.getDeclaredMethod("tide");
      tideMethod.setAccessible(true);
      tideHandle = MethodHandles.lookup().unreflect(tideMethod).bindTo(idleCounter);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("Cannot bind WaveCounter.tide()", e);
    }
    HealthView healthView = new ClusterHealth(30_000L, 0L, false, 0L);
    healthView.onHeartbeat(new WorkerHeartbeatMessage(0L, "worker-1", 1L, null));
    ConsistentHashRing ring = new ConsistentHashRing(150);
    reporter = new DefaultKeyReporter((target, message) -> true, "bench", 1_024, 0, 1, ring, healthView);
    reporter.start();

    String[] keys = new String[BATCH_KEYS];
    long[] counts = new long[BATCH_KEYS];
    long sum = 0L;
    for (int i = 0; i < BATCH_KEYS; i++) {
      keys[i] = "k:" + i;
      counts[i] = 2L;
      sum += 2L;
    }
    activeBatch = new TideSnapshot(keys, counts, BATCH_KEYS, sum, 50L);

    ZetaCacheProperties cacheProps = new ZetaCacheProperties();
    ZetaDetectorProperties detectorProps = new ZetaDetectorProperties();
    ZetaLoadProperties loadProps = new ZetaLoadProperties();
    Cache<String, CacheEntry> caffeine = HitPathAuditBenchmark.buildL1Table(cacheProps);
    EntryLifecycle entryLifecycle = new EntryLifecycle(caffeine, cacheProps);
    BackgroundRefresher refresher = new DefaultBackgroundRefresher(
      caffeine,
      new BackgroundReloader(Runnable::run, Runnable::run, loadProps.refreshTimeoutMillis(), null),
      entryLifecycle,
      10
    );
    HeavyKeeper sketch = new HeavyKeeper(
      detectorProps.getTopK(),
      ZetaDetectorProperties.WIDTH,
      ZetaDetectorProperties.DEPTH,
      ZetaDetectorProperties.DECAY,
      detectorProps.getMinCount(),
      ZetaDetectorProperties.EXPELLED_QUEUE_CAPACITY,
      ZetaDetectorProperties.SKETCH_WINDOW_COUNT,
      true
    );
    AccessCounter accessCounter = new AccessCounter(new HotKeyDetector(sketch), reporter, scheduler, 50L, 500L);
    cache = new HotKeyCache(
      caffeine,
      new HotHitBenchmark.PassThroughFlight(),
      entryLifecycle,
      refresher,
      accessCounter,
      new BroadcastBuffer(scheduler, null, 500, null),
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      null
    );
  }

  @TearDown(Level.Trial)
  public void tearDown() {
    reporter.stop();
    idleCounter.destroy();
    scheduler.shutdownNow();
  }

  @Benchmark
  public void waveCounter_idleTide() throws Throwable {
    tideHandle.invokeExact();
  }

  @Benchmark
  public void waveCounter_activeTide() throws Throwable {
    idleCounter.count("hot:1", 1L);
    tideHandle.invokeExact();
  }

  @Benchmark
  public void reporter_singleWorkerPublishBatch() {
    reporter.publishBatch(activeBatch);
  }

  @Benchmark
  public void hotKeyCache_putLocal() {
    int idx = (keyIndex + 1) & 63;
    keyIndex = idx;
    cache.put("put:" + idx, "val", 60_000L, 0L, false, false);
  }
}
