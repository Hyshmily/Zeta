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
package io.github.hyshmily.zeta.benchmark.accuracy;

import io.github.hyshmily.zeta.autoconfigure.ZetaDetectorProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaReportProperties;
import io.github.hyshmily.zeta.benchmark.accuracy.WorkloadGenerator.ScenarioSpec;
import io.github.hyshmily.zeta.counter.WaveCounter;
import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeper;
import io.github.hyshmily.zeta.reporting.DefaultKeyReporter;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.config.DetectionSettings;
import io.github.hyshmily.zeta.worker.detection.DecisionSink;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.rule.SliceTotalWindow;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowLayoutAccess;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import io.github.hyshmily.zeta.worker.dispatch.WorkerBroadcaster;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.Delayed;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.openjdk.jol.info.ClassLayout;

/**
 * Replays a deterministic workload through real Zeta App and Worker components in one JVM under
 * frozen {@link TimeSource} steps, comparing delivered App decisions against
 * {@link ExactWindowOracle}.
 *
 * <p>App side runs {@link WaveCounter}, {@link HeavyKeeper}, {@link DefaultKeyReporter}, and
 * {@link WireCodec#encodeReport}. Worker side runs {@link ReportConsumer},
 * {@link DetectionPipeline}, {@link SlidingWindowDetector} (with {@code AdmissionGate} and
 * {@code SamplingReclaimer}), {@link RuleResolver}, {@link HotKeyRegistry}, {@link CoolingWheels},
 * {@link WorkerBroadcaster}, and {@link DecisionDispatcher} decoding outbound frames through
 * {@link WireCodec#decodeDecision}.
 */
final class PipelineReplayHarness {

  private static final long BASE_WALL_MS = 1_767_225_600_000L;
  private static final long BASE_MONO_MS = 1_767_225_600_000L;
  private static final long FADING_INTERVAL_MS = 500L;
  private static final long WORKER_EPOCH = 1L;
  private static final long CHM_NODE_BYTES = 32L;
  private static final int WAVE_COUNTER_CAPACITY = 100_000;
  private static final int RING_VIRTUAL_NODES = 150;
  private static final int DISPATCHER_RATE = 100_000;
  private static final int DISPATCHER_BURST = 1_024;
  private static final String WORKER_ID = "worker-1";
  private static final String APP_NAME = "accuracy-audit";

  private static final long KEY_WINDOW_BYTES = ClassLayout.parseClass(
    SlidingWindowLayoutAccess.keyWindowClass()
  ).instanceSize();
  private static final long HE_BYTES = ClassLayout.parseClass(HE.class).instanceSize();

  /** Complete measured outcome for one scenario run. */
  record ScenarioResult(
    ScenarioSpec spec,
    WindowGeometry geometry,
    int admitThreshold,
    double precision,
    double recall,
    double f1,
    long ttdP50Ms,
    long ttdP95Ms,
    long ttdP99Ms,
    int ttdSamples,
    long ttcP50Ms,
    long ttcP95Ms,
    int ttcSamples,
    long falseHotKeys,
    long nonHotUniverse,
    long peakTrackedWindows,
    long peakHotKeys,
    long estimatedWorkerHeapBytes,
    long totalEvents,
    long rejectedNewKeys,
    long staleEvictions,
    long capacityEvictions,
    long elapsedWallMs,
    double eventsPerSecond,
    long trueHotTransitions,
    long appHotDecisions,
    long appCoolDecisions,
    long waveColdDrops,
    int heavyKeeperTopKSize
  ) {}

  private PipelineReplayHarness() {}

  /** Returns the measured JOL instance size of {@code SlidingWindowDetector.KeyWindow}. */
  static long keyWindowBytes() {
    return KEY_WINDOW_BYTES;
  }

  /** Returns the measured JOL instance size of {@code HE}. */
  static long heBytes() {
    return HE_BYTES;
  }

  /** Computes conservative upper-bound Worker heap bytes for windows, HOT seats, and gate tables. */
  static long estimateWorkerHeapBytes(
    WindowGeometry geometry,
    long maxTrackedKeys,
    int admitThreshold,
    long peakTrackedWindows,
    long peakHotKeys
  ) {
    long ringBytes = ClassLayout.parseInstance(new long[geometry.alignedSlices() << 1]).instanceSize();
    long gateBytes = (maxTrackedKeys > 0L || admitThreshold > 0) ? 2L * admitGateBlockBytes(maxTrackedKeys) : 0L;
    long windowBytes = peakTrackedWindows * (KEY_WINDOW_BYTES + ringBytes + CHM_NODE_BYTES);
    long hotBytes = peakHotKeys * (HE_BYTES + CHM_NODE_BYTES);
    return gateBytes + windowBytes + hotBytes;
  }

  private static long admitGateBlockBytes(long maxTrackedKeys) {
    long minBytes = 1L << 13;
    long maxBytes = 1L << 20;
    if (maxTrackedKeys <= 0L || maxTrackedKeys >= maxBytes) {
      return maxBytes;
    }
    int target = (int) Math.max(minBytes, maxTrackedKeys);
    return 1L << (Integer.SIZE - Integer.numberOfLeadingZeros(target - 1));
  }

  /** Runs a single scenario end to end and returns all measured accuracy and resource metrics. */
  static ScenarioResult run(ScenarioSpec spec, long seed) {
    WindowGeometry geometry = WindowGeometry.of(spec.windowMs(), DetectionSettings.INTERNAL_SLICES);
    HotKeyRule targetRule = buildTargetRule(spec, geometry);
    RuleSet ruleSet = buildRuleSet(spec, geometry, targetRule);
    int admitThreshold =
      spec.maxTrackedKeys() > 0L ? SlidingWindowDetector.admitThresholdFor(ruleSet.minHotCount()) : 0;

    long startMono = BASE_MONO_MS;
    TimeSource.freeze(BASE_WALL_MS, startMono);

    ManualScheduler scheduler = new ManualScheduler(startMono);
    AtomicLong waveNanos = new AtomicLong(0L);
    AtomicLong totalEvents = new AtomicLong(0L);
    AtomicLong publishedKeys = new AtomicLong(0L);
    AtomicLong receivedKeys = new AtomicLong(0L);
    AtomicLong submittedDecisions = new AtomicLong(0L);
    AtomicLong settledDecisions = new AtomicLong(0L);
    AtomicLong appHotDecisions = new AtomicLong(0L);
    AtomicLong appCoolDecisions = new AtomicLong(0L);
    AtomicLong trueHotTransitions = new AtomicLong(0L);
    AtomicBoolean reliefPending = new AtomicBoolean(false);

    ReentrantLock reporterLock = new ReentrantLock();
    Condition reporterIdle = reporterLock.newCondition();
    ReentrantLock dispatcherLock = new ReentrantLock();
    Condition dispatcherIdle = dispatcherLock.newCondition();

    Set<String> appHot = new HashSet<>();
    Set<String> everAppHot = new HashSet<>();
    Map<String, Long> pendingHotMs = new HashMap<>();
    Map<String, Long> pendingCoolMs = new HashMap<>();
    List<Long> ttdSamples = new ArrayList<>();
    List<Long> ttcSamples = new ArrayList<>();
    AtomicLong currentMonoRef = new AtomicLong(startMono);

    CountingMetrics metrics = new CountingMetrics(APP_NAME, () -> {
      long done = settledDecisions.incrementAndGet();
      if (done == submittedDecisions.get()) {
        dispatcherLock.lock();
        try {
          dispatcherIdle.signalAll();
        } finally {
          dispatcherLock.unlock();
        }
      }
    });

    SlidingWindowDetector detector = new SlidingWindowDetector(geometry, spec.maxTrackedKeys(), admitThreshold);
    detector.setOnRelief(() -> reliefPending.set(true));
    RuleResolver rules = new RuleResolver(ruleSet, spec.maxHotKeys(), metrics, geometry, null, spec.maxTrackedKeys());
    CoolingWheels wheels = new CoolingWheels(1);
    HotKeyRegistry registry = new HotKeyRegistry(
      spec.maxHotKeys(),
      metrics,
      new AtomicLong(0L),
      detector::windowSumAt,
      wheels
    );

    int queueCapacity = Math.max(DetectionSettings.MIN_QUEUE_CAPACITY, spec.maxHotKeys());
    long liveCapacity = (long) spec.maxHotKeys() + 2L * queueCapacity;
    long maxAcceptedEntries = Math.max(65_536L, 4L * liveCapacity);

    FrameSender appReceiver = frame -> {
      WorkerDecision decision = WireCodec.decodeDecision(frame, APP_NAME::equals);
      if (decision == null) {
        return 0;
      }
      long nowMs = currentMonoRef.get();
      String key = decision.key();
      if (decision.kind() == DecisionKind.HOT) {
        appHotDecisions.incrementAndGet();
        everAppHot.add(key);
        boolean added = appHot.add(key);
        Long oracleHotAt = pendingHotMs.remove(key);
        if (added && oracleHotAt != null && nowMs >= oracleHotAt) {
          ttdSamples.add(nowMs - oracleHotAt);
        }
      } else {
        appCoolDecisions.incrementAndGet();
        boolean removed = appHot.remove(key);
        Long oracleCoolAt = pendingCoolMs.remove(key);
        if (removed && oracleCoolAt != null && nowMs >= oracleCoolAt) {
          ttcSamples.add(nowMs - oracleCoolAt);
        }
      }
      return 1;
    };

    WorkerBroadcaster broadcaster = new WorkerBroadcaster(
      appReceiver,
      new WorkerIdentity(WORKER_ID, WORKER_EPOCH),
      APP_NAME,
      metrics,
      DetectionSettings.MAX_DECISION_AGE_MS,
      maxAcceptedEntries
    );
    DecisionDispatcher dispatcher = new DecisionDispatcher(
      queueCapacity,
      queueCapacity,
      DISPATCHER_RATE,
      DISPATCHER_RATE,
      DISPATCHER_BURST,
      DISPATCHER_BURST,
      DetectionSettings.MAX_DECISION_AGE_MS,
      broadcaster,
      metrics,
      registry::abort,
      registry::isCurrent
    );
    DecisionSink trackedSink = new DecisionSink() {
      @Override
      public void submit(HE promoted) {
        submittedDecisions.incrementAndGet();
        dispatcher.submit(promoted);
      }

      @Override
      public void submit(ZetaDecision decision) {
        submittedDecisions.incrementAndGet();
        dispatcher.submit(decision);
      }
    };

    SliceTotalWindow trafficWindow = new SliceTotalWindow(geometry);
    long retentionMs = Math.max(DetectionSettings.MIN_RETENTION_MS, geometry.windowMs());
    DetectionPipeline pipeline = new DetectionPipeline(detector, rules, registry, trackedSink, retentionMs, true);
    ReportConsumer reportConsumer = new ReportConsumer(pipeline, WORKER_EPOCH, metrics, APP_NAME, trafficWindow);

    SingleWorkerHealth healthView = new SingleWorkerHealth(WORKER_ID, WORKER_EPOCH);
    ConsistentHashRing ring = new ConsistentHashRing(RING_VIRTUAL_NODES);
    ring.rebuild(Set.of(WORKER_ID));

    ReportSink reportSink = (workerNodeId, message) -> {
      WireFrame frame = WireCodec.encodeReport(message);
      reportConsumer.onFrame(frame);
      long done = receivedKeys.addAndGet(message.size());
      if (done == publishedKeys.get()) {
        reporterLock.lock();
        try {
          reporterIdle.signalAll();
        } finally {
          reporterLock.unlock();
        }
      }
      return true;
    };

    DefaultKeyReporter reporter = new DefaultKeyReporter(
      reportSink,
      APP_NAME,
      ZetaReportProperties.QUEUE_CAPACITY,
      (int) ZetaReportProperties.QUEUE_OFFER_TIMEOUT_MS,
      1,
      ring,
      healthView
    );
    HeavyKeeper heavyKeeper = new HeavyKeeper(
      100,
      ZetaDetectorProperties.WIDTH,
      ZetaDetectorProperties.DEPTH,
      ZetaDetectorProperties.DECAY,
      10,
      ZetaDetectorProperties.EXPELLED_QUEUE_CAPACITY,
      ZetaDetectorProperties.SKETCH_WINDOW_COUNT,
      true,
      () -> new SplittableRandom(seed ^ spec.name().hashCode())
    );
    WaveCounter waveCounter = new WaveCounter(
      snapshot -> {
        heavyKeeper.ingestBatch(snapshot.keys(), snapshot.counts(), snapshot.size());
        heavyKeeper.expelled().clear();
        if (snapshot.size() > 0) {
          publishedKeys.addAndGet(snapshot.size());
          reporter.publishBatch(snapshot);
          awaitCounter(reporterLock, reporterIdle, receivedKeys, publishedKeys, "DefaultKeyReporter");
        }
      },
      WAVE_COUNTER_CAPACITY,
      scheduler,
      spec.reportIntervalMs(),
      () -> waveNanos.getAndAdd(1_000_000L)
    );

    ExactWindowOracle oracle = new ExactWindowOracle(geometry, targetRule, spec.rulePrefix(), startMono);
    ExactWindowOracle.TransitionListener oracleListener = new ExactWindowOracle.TransitionListener() {
      @Override
      public void onOracleHot(String key, long nowMonoMs) {
        trueHotTransitions.incrementAndGet();
        if (!appHot.contains(key)) {
          pendingHotMs.put(key, nowMonoMs);
        }
        pendingCoolMs.remove(key);
      }

      @Override
      public void onOracleCool(String key, long nowMonoMs) {
        if (appHot.contains(key)) {
          pendingCoolMs.put(key, nowMonoMs);
        }
        pendingHotMs.remove(key);
      }
    };

    WorkloadGenerator.Stream stream = WorkloadGenerator.createStream(spec, seed);
    long tp = 0L;
    long fp = 0L;
    long fn = 0L;
    long peakTrackedWindows = 0L;
    long peakHotKeys = 0L;
    long nextFadingMs = FADING_INTERVAL_MS;
    long nextSweepMs = DetectionSettings.SWEEP_INTERVAL_MS;

    long wallStartNanos = System.nanoTime();
    try {
      reporter.start();
      dispatcher.start();
      waveCounter.afterPropertiesSet();

      for (long elapsedMs = 0L; elapsedMs <= spec.durationMs(); elapsedMs += spec.tickMs()) {
        long nowWall = BASE_WALL_MS + elapsedMs;
        long nowMono = BASE_MONO_MS + elapsedMs;
        currentMonoRef.set(nowMono);
        TimeSource.freeze(nowWall, nowMono);

        if (elapsedMs < spec.durationMs()) {
          stream.emitTick(elapsedMs, spec.tickMs(), key -> {
            totalEvents.incrementAndGet();
            waveCounter.count(key, 1L);
            oracle.record(key, 1L, nowMono);
          });
        }

        // Update oracle before flushing the tide so same-tick detections pair with TTD = 0 ms.
        oracle.evaluateTransitions(nowMono, oracleListener);

        scheduler.runDue(nowMono);
        awaitCounter(reporterLock, reporterIdle, receivedKeys, publishedKeys, "DefaultKeyReporter");

        if (reliefPending.compareAndSet(true, false) || elapsedMs >= nextSweepMs) {
          pipeline.sweep();
          if (elapsedMs >= nextSweepMs) {
            nextSweepMs = elapsedMs + DetectionSettings.SWEEP_INTERVAL_MS;
          }
        }

        if (elapsedMs >= nextFadingMs) {
          heavyKeeper.fading();
          nextFadingMs = elapsedMs + FADING_INTERVAL_MS;
        }

        stepCooling(registry, trackedSink, nowMono);
        awaitCounter(dispatcherLock, dispatcherIdle, settledDecisions, submittedDecisions, "DecisionDispatcher");

        peakTrackedWindows = Math.max(peakTrackedWindows, detector.activeWindows());
        peakHotKeys = Math.max(peakHotKeys, registry.size());

        if (elapsedMs > 0L && elapsedMs % spec.probeIntervalMs() == 0L) {
          Set<String> truth = oracle.currentHot();
          for (String key : appHot) {
            if (truth.contains(key)) {
              tp++;
            } else {
              fp++;
            }
          }
          for (String key : truth) {
            if (!appHot.contains(key)) {
              fn++;
            }
          }
        }
      }

      long reporterDrops = checkNoReporterDrops(reporter);
      if (reporterDrops > 0L) {
        throw new IllegalStateException("Unexpected reporter drops in scenario " + spec.name() + ": " + reporterDrops);
      }
    } finally {
      waveCounter.destroy();
      reporter.stop();
      dispatcher.shutdown();
      TimeSource.unfreeze();
    }

    long elapsedWallMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - wallStartNanos));
    double eventsPerSec = (totalEvents.get() * 1_000.0d) / elapsedWallMs;

    Set<String> everTrueHot = oracle.everTrueHot();
    long falseHotKeys = 0L;
    for (String key : everAppHot) {
      if (!everTrueHot.contains(key)) {
        falseHotKeys++;
      }
    }

    double precision = (tp + fp) == 0L ? Double.NaN : (double) tp / (double) (tp + fp);
    double recall = (tp + fn) == 0L ? Double.NaN : (double) tp / (double) (tp + fn);
    double f1 = (Double.isNaN(precision) || Double.isNaN(recall) || precision + recall == 0.0d)
      ? Double.NaN
      : (2.0d * precision * recall) / (precision + recall);

    long[] ttdSorted = toSortedArray(ttdSamples);
    long[] ttcSorted = toSortedArray(ttcSamples);
    long estHeapBytes = estimateWorkerHeapBytes(
      geometry,
      spec.maxTrackedKeys(),
      admitThreshold,
      peakTrackedWindows,
      peakHotKeys
    );

    return new ScenarioResult(
      spec,
      geometry,
      admitThreshold,
      precision,
      recall,
      f1,
      percentile(ttdSorted, 0.50d),
      percentile(ttdSorted, 0.95d),
      percentile(ttdSorted, 0.99d),
      ttdSorted.length,
      percentile(ttcSorted, 0.50d),
      percentile(ttcSorted, 0.95d),
      ttcSorted.length,
      falseHotKeys,
      Math.max(0L, stream.distinctKeysSeen() - everTrueHot.size()),
      peakTrackedWindows,
      peakHotKeys,
      estHeapBytes,
      totalEvents.get(),
      detector.rejectedNewKeys(),
      detector.staleEvictions(),
      detector.capacityEvictions(),
      elapsedWallMs,
      eventsPerSec,
      trueHotTransitions.get(),
      appHotDecisions.get(),
      appCoolDecisions.get(),
      waveCounter.coldCapacityDrops(),
      heavyKeeper.estimatedSize()
    );
  }

  private static HotKeyRule buildTargetRule(ScenarioSpec spec, WindowGeometry geometry) {
    long hotCount = geometry.toWindowCount(spec.hotQps());
    long coolCount = geometry.toWindowCount(spec.coolQps());
    if (spec.rulePrefix() != null) {
      return new HotKeyRule(
        spec.name() + "-prefix",
        MatchType.PREFIX,
        spec.rulePrefix(),
        10,
        0,
        hotCount,
        coolCount,
        spec.coolForMs(),
        geometry.windowMs(),
        null,
        spec.hotShare(),
        spec.surgeRatio()
      );
    }
    return new HotKeyRule(
      "defaults",
      MatchType.REGEX,
      ".*",
      Integer.MIN_VALUE,
      -1,
      hotCount,
      coolCount,
      spec.coolForMs(),
      geometry.windowMs(),
      null,
      spec.hotShare(),
      spec.surgeRatio()
    );
  }

  private static RuleSet buildRuleSet(ScenarioSpec spec, WindowGeometry geometry, HotKeyRule targetRule) {
    if (spec.rulePrefix() == null) {
      return RuleSet.of(List.of(), targetRule);
    }
    HotKeyRule fallback = new HotKeyRule(
      "defaults",
      MatchType.REGEX,
      ".*",
      Integer.MIN_VALUE,
      -1,
      geometry.toWindowCount(1_000_000L),
      geometry.toWindowCount(100_000L),
      spec.coolForMs(),
      geometry.windowMs(),
      null
    );
    return RuleSet.of(List.of(targetRule), fallback);
  }

  private static void stepCooling(HotKeyRegistry registry, DecisionSink sink, long nowMonoMs) {
    List<HE> snapshot = List.copyOf(registry.hotEntries());
    for (HE entry : snapshot) {
      if (!entry.retired() && nowMonoMs >= entry.nextCheckAt()) {
        ZetaDecision cooled = registry.evaluate(entry);
        if (cooled != null) {
          sink.submit(cooled);
        }
      }
    }
  }

  private static long checkNoReporterDrops(DefaultKeyReporter reporter) {
    var d = reporter.dispatcherStats();
    var r = reporter.routingStats();
    long total = 0L;
    if (d != null) {
      total += d.dropped() + d.publishFailed() + d.expiredDeadTarget() + d.expiredStale();
    }
    if (r != null) {
      total += r.refusedKeys() + r.unroutableKeys() + r.workerDeadKeys();
    }
    return total;
  }

  private static void awaitCounter(
    ReentrantLock lock,
    Condition idle,
    AtomicLong actual,
    AtomicLong expected,
    String label
  ) {
    long target = expected.get();
    if (actual.get() >= target) {
      return;
    }
    lock.lock();
    try {
      long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
      while (actual.get() < expected.get()) {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0L) {
          throw new IllegalStateException(
            "Timed out waiting for " + label + ": actual=" + actual.get() + ", expected=" + expected.get()
          );
        }
        try {
          idle.awaitNanos(remaining);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("Interrupted waiting for " + label, e);
        }
      }
    } finally {
      lock.unlock();
    }
  }

  private static long[] toSortedArray(List<Long> values) {
    long[] arr = new long[values.size()];
    for (int i = 0; i < arr.length; i++) {
      arr[i] = values.get(i);
    }
    Arrays.sort(arr);
    return arr;
  }

  private static long percentile(long[] sorted, double p) {
    if (sorted.length == 0) {
      return -1L;
    }
    int idx = (int) Math.ceil(p * sorted.length) - 1;
    return sorted[Math.max(0, Math.min(sorted.length - 1, idx))];
  }

  /** Subclass exposing exact completion notifications for every settled decision outcome. */
  private static final class CountingMetrics extends WorkerDetectionMetrics {

    private final Runnable onSettled;

    CountingMetrics(String appName, Runnable onSettled) {
      super(null, appName);
      this.onSettled = onSettled;
    }

    @Override
    public void countSentDecision(DecisionKind kind) {
      super.countSentDecision(kind);
      onSettled.run();
    }

    @Override
    public void countDroppedDecision(DecisionKind kind) {
      super.countDroppedDecision(kind);
      onSettled.run();
    }

    @Override
    public void countUndeliveredDecision(DecisionKind kind) {
      super.countUndeliveredDecision(kind);
      onSettled.run();
    }

    @Override
    public void countElidedDecision(DecisionKind kind) {
      super.countElidedDecision(kind);
      onSettled.run();
    }

    @Override
    public void countSupersededDecision(DecisionKind kind) {
      super.countSupersededDecision(kind);
      onSettled.run();
    }

    @Override
    public void countExpiredDecision(DecisionKind kind) {
      super.countExpiredDecision(kind);
      onSettled.run();
    }
  }

  /** Single-Worker always-alive {@link HealthView} for offline replay. */
  private static final class SingleWorkerHealth implements HealthView {

    private final Set<String> workerSet;
    private final String workerId;
    private final long epoch;

    SingleWorkerHealth(String workerId, long epoch) {
      this.epoch = epoch;
      this.workerId = workerId;
      this.workerSet = Set.of(workerId);
    }

    @Override
    public long getLastAnyHeartbeatTime() {
      return TimeSource.monotonicMillis();
    }

    @Override
    public void onHeartbeat(WorkerHeartbeatMessage hb) {}

    @Override
    public void removeRecord(String workerId) {}

    @Override
    public void setMinAliveWorkers(int minAliveWorkers) {}

    @Override
    public boolean isClusterHealthy() {
      return true;
    }

    @Override
    public Set<String> getAliveWorkerIds() {
      return workerSet;
    }

    @Override
    public Set<String> getAllWorkerIds() {
      return workerSet;
    }

    @Override
    public boolean isAlive(String workerId) {
      return this.workerId.equals(workerId);
    }

    @Override
    public long epochOf(String workerId) {
      return this.workerId.equals(workerId) ? epoch : UNKNOWN_EPOCH;
    }
  }

  /** Deterministic threadless {@link ScheduledExecutorService} driven by virtual time. */
  private static final class ManualScheduler extends AbstractExecutorService implements ScheduledExecutorService {

    private final PriorityQueue<Task> queue = new PriorityQueue<>(
      Comparator.comparingLong((Task t) -> t.dueMs).thenComparingLong(t -> t.seq)
    );
    private long currentMonoMs;
    private boolean shutdown;
    private long seq;

    ManualScheduler(long startMonoMs) {
      this.currentMonoMs = startMonoMs;
    }

    void runDue(long nowMonoMs) {
      this.currentMonoMs = nowMonoMs;
      while (!shutdown) {
        Task next = queue.peek();
        if (next == null || next.dueMs > nowMonoMs) {
          return;
        }
        queue.poll();
        if (!next.cancelled) {
          next.done = true;
          next.command.run();
        }
      }
    }

    @Override
    public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
      long dueMs = currentMonoMs + Math.max(0L, unit.toMillis(delay));
      Task task = new Task(command, dueMs, seq++);
      queue.offer(task);
      return task;
    }

    @Override
    public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
      throw new UnsupportedOperationException("Callable scheduling unused");
    }

    @Override
    public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay, long period, TimeUnit unit) {
      throw new UnsupportedOperationException("Fixed-rate scheduling unused");
    }

    @Override
    public ScheduledFuture<?> scheduleWithFixedDelay(Runnable command, long initialDelay, long delay, TimeUnit unit) {
      throw new UnsupportedOperationException("Fixed-delay scheduling unused");
    }

    @Override
    public void shutdown() {
      shutdown = true;
      queue.clear();
    }

    @Override
    public List<Runnable> shutdownNow() {
      shutdown();
      return Collections.emptyList();
    }

    @Override
    public boolean isShutdown() {
      return shutdown;
    }

    @Override
    public boolean isTerminated() {
      return shutdown;
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) {
      return true;
    }

    @Override
    public void execute(Runnable command) {
      command.run();
    }

    private final class Task implements ScheduledFuture<Void> {

      final Runnable command;
      final long dueMs;
      final long seq;
      boolean cancelled;
      boolean done;

      Task(Runnable command, long dueMs, long seq) {
        this.command = command;
        this.dueMs = dueMs;
        this.seq = seq;
      }

      @Override
      public long getDelay(TimeUnit unit) {
        return unit.convert(dueMs - currentMonoMs, TimeUnit.MILLISECONDS);
      }

      @Override
      public int compareTo(Delayed other) {
        return Long.compare(getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
      }

      @Override
      public boolean cancel(boolean mayInterruptIfRunning) {
        if (done) {
          return false;
        }
        cancelled = true;
        return queue.remove(this);
      }

      @Override
      public boolean isCancelled() {
        return cancelled;
      }

      @Override
      public boolean isDone() {
        return done || cancelled;
      }

      @Override
      public Void get() {
        return null;
      }

      @Override
      public Void get(long timeout, TimeUnit unit) {
        return null;
      }
    }
  }
}
