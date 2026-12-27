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

import java.util.List;
import java.util.SplittableRandom;

/**
 * Deterministic seeded workload generator producing the accuracy benchmark scenarios in fixed
 * virtual-time ticks.
 *
 * <p>Zipf and steady key pools are allocated once per scenario; one-shot cold keys are formatted
 * lazily per tick so they remain young-generation garbage instead of pinning heap across the run.
 */
final class WorkloadGenerator {

  static final long DEFAULT_WINDOW_MS = 1_000L;
  static final long DEFAULT_REPORT_INTERVAL_MS = 50L;
  static final long DEFAULT_TICK_MS = 10L;
  static final long DEFAULT_PROBE_INTERVAL_MS = 100L;
  static final int DEFAULT_MAX_HOT_KEYS = 10_000;

  private static final int ZIPF_KEY_SPACE = 10_000;
  private static final int ZIPF_TOTAL_QPS = 100_000;
  private static final long ZIPF_DURATION_MS = 30_000L;

  private static final int FLASH_KEY_COUNT = 10;
  private static final int FLASH_BG_HOT_COUNT = 10;
  private static final int FLASH_BG_WARM_COUNT = 500;
  private static final int FLASH_BASE_QPS = 5;
  private static final int FLASH_PEAK_QPS = 2_000;
  private static final long FLASH_START_MS = 8_000L;
  private static final long FLASH_END_MS = 18_000L;

  private static final int FLOOD_COLD_QPS = 50_000;
  private static final int FLOOD_HOT_KEYS = 50;
  private static final int FLOOD_HOT_QPS = 1_500;
  private static final long FLOOD_MAX_TRACKED_KEYS = 50_000L;

  private static final int DRIFT_SET_SIZE = 30;
  private static final int DRIFT_HOT_QPS = 1_500;
  private static final int DRIFT_COLD_QPS = 5;
  private static final int DRIFT_WARM_COUNT = 200;
  private static final int DRIFT_WARM_QPS = 50;
  private static final long DRIFT_EPOCH_MS = 15_000L;
  private static final long DRIFT_DURATION_MS = 45_000L;

  private static final int STORM_DOMINANT_COUNT = 20;
  private static final int STORM_DOMINANT_QPS = 8_000;
  private static final int STORM_ELEVATED_COUNT = 500;
  private static final int STORM_ELEVATED_QPS = 200;
  private static final int STORM_LOW_COUNT = 9_500;
  private static final int STORM_LOW_TOTAL_QPS = 100_000;

  private static final int SURGE_STEADY_COUNT = 50;
  private static final int SURGE_STEADY_QPS = 80;
  private static final int SURGE_SPIKE_COUNT = 20;
  private static final int SURGE_SPIKE_BASE_QPS = 10;
  private static final int SURGE_SPIKE_PEAK_QPS = 150;
  private static final int SURGE_COLD_BG_COUNT = 200;
  private static final int SURGE_COLD_BG_QPS = 5;
  private static final long SURGE_START_MS = 10_000L;
  private static final long SURGE_END_MS = 20_000L;

  /** Receiver for one generated access event inside a virtual-time tick. */
  @FunctionalInterface
  interface EventConsumer {
    void accept(String key);
  }

  /** Complete immutable configuration of one accuracy scenario. */
  record ScenarioSpec(
    String name,
    String rulePrefix,
    String description,
    String falseHotDenominator,
    long durationMs,
    long windowMs,
    long reportIntervalMs,
    long tickMs,
    long probeIntervalMs,
    int hotQps,
    int coolQps,
    long coolForMs,
    double hotShare,
    double surgeRatio,
    long maxTrackedKeys,
    int maxHotKeys
  ) {}

  private WorkloadGenerator() {}

  /** Returns all built-in accuracy scenarios in canonical report order. */
  static List<ScenarioSpec> allScenarios() {
    return List.of(
      zipfSpec("zipf-0.8", 0.8d),
      zipfSpec("zipf-1.0", 1.0d),
      zipfSpec("zipf-1.2", 1.2d),
      zipfSpec("zipf-1.4", 1.4d),
      new ScenarioSpec(
        "flash-crowd",
        null,
        "10 keys 5->2000->5 QPS (10s burst) + 10 bg hot (1200 QPS) + 500 bg warm (40 QPS)",
        "non-hot keys seen (bg-warm + any unpromoted)",
        30_000L,
        DEFAULT_WINDOW_MS,
        DEFAULT_REPORT_INTERVAL_MS,
        DEFAULT_TICK_MS,
        DEFAULT_PROBE_INTERVAL_MS,
        1_000,
        100,
        3_000L,
        0.0d,
        0.0d,
        50_000L,
        DEFAULT_MAX_HOT_KEYS
      ),
      new ScenarioSpec(
        "cold-key-flood",
        null,
        "50k/s one-shot unique cold keys + 50 hot keys at 1500 QPS",
        "unique non-hot cold-flood keys seen (~1.5M)",
        30_000L,
        DEFAULT_WINDOW_MS,
        DEFAULT_REPORT_INTERVAL_MS,
        DEFAULT_TICK_MS,
        DEFAULT_PROBE_INTERVAL_MS,
        1_000,
        100,
        3_000L,
        0.0d,
        0.0d,
        FLOOD_MAX_TRACKED_KEYS,
        DEFAULT_MAX_HOT_KEYS
      ),
      new ScenarioSpec(
        "bimodal-drift",
        null,
        "30 hot keys swap A<->B every 15s (1500 vs 5 QPS) + 200 warm (50 QPS)",
        "non-hot warm keys seen (200)",
        DRIFT_DURATION_MS,
        DEFAULT_WINDOW_MS,
        DEFAULT_REPORT_INTERVAL_MS,
        DEFAULT_TICK_MS,
        DEFAULT_PROBE_INTERVAL_MS,
        1_000,
        100,
        3_000L,
        0.0d,
        0.0d,
        50_000L,
        DEFAULT_MAX_HOT_KEYS
      ),
      new ScenarioSpec(
        "prefix-storm-share",
        "storm:",
        "10k storm:* keys totaling 200k QPS (500@200 + 9500@10.5) + 20 dominant@8000 QPS",
        "non-dominant storm:* keys seen (10,000)",
        30_000L,
        DEFAULT_WINDOW_MS,
        DEFAULT_REPORT_INTERVAL_MS,
        DEFAULT_TICK_MS,
        DEFAULT_PROBE_INTERVAL_MS,
        100,
        10,
        3_000L,
        0.02d,
        0.0d,
        50_000L,
        DEFAULT_MAX_HOT_KEYS
      ),
      new ScenarioSpec(
        "surge-spike",
        null,
        "50 steady@80 QPS vs 20 spike 10->150->10 QPS (10s) + 200 cold@5 QPS",
        "non-surging keys seen (50 steady + 200 cold)",
        30_000L,
        DEFAULT_WINDOW_MS,
        DEFAULT_REPORT_INTERVAL_MS,
        DEFAULT_TICK_MS,
        DEFAULT_PROBE_INTERVAL_MS,
        50,
        20,
        3_000L,
        0.0d,
        5.0d,
        50_000L,
        DEFAULT_MAX_HOT_KEYS
      )
    );
  }

  private static ScenarioSpec zipfSpec(String name, double skew) {
    return new ScenarioSpec(
      name,
      null,
      String.format("10,000 keys, Zipf(s=%.1f), 100k QPS total", skew),
      "distinct non-hot keys seen",
      ZIPF_DURATION_MS,
      DEFAULT_WINDOW_MS,
      DEFAULT_REPORT_INTERVAL_MS,
      DEFAULT_TICK_MS,
      DEFAULT_PROBE_INTERVAL_MS,
      500,
      50,
      3_000L,
      0.0d,
      0.0d,
      50_000L,
      DEFAULT_MAX_HOT_KEYS
    );
  }

  /** Creates a stateful deterministic event stream for {@code spec}. */
  static Stream createStream(ScenarioSpec spec, long seed) {
    SplittableRandom rng = new SplittableRandom(seed ^ spec.name().hashCode());
    return switch (spec.name()) {
      case "zipf-0.8" -> new ZipfStream(rng, 0.8d);
      case "zipf-1.0" -> new ZipfStream(rng, 1.0d);
      case "zipf-1.2" -> new ZipfStream(rng, 1.2d);
      case "zipf-1.4" -> new ZipfStream(rng, 1.4d);
      case "flash-crowd" -> new FlashCrowdStream(rng);
      case "cold-key-flood" -> new ColdKeyFloodStream();
      case "bimodal-drift" -> new BimodalDriftStream(rng);
      case "prefix-storm-share" -> new PrefixStormStream(rng);
      case "surge-spike" -> new SurgeSpikeStream(rng);
      default -> throw new IllegalArgumentException("Unknown scenario: " + spec.name());
    };
  }

  /** Stateful tick-by-tick workload emitter. */
  interface Stream {
    void emitTick(long elapsedMs, long tickMs, EventConsumer consumer);

    /** Exact count of distinct keys emitted so far. */
    long distinctKeysSeen();
  }

  private static String[] keyPool(String prefix, int count) {
    String[] pool = new String[count];
    for (int i = 0; i < count; i++) {
      pool[i] = prefix + i;
    }
    return pool;
  }

  /** Draws an exact deterministic count per tick with fractional QPS remainder carried via RNG. */
  private static int eventsForTick(int qps, long tickMs, SplittableRandom rng) {
    long scaled = (long) qps * tickMs;
    int base = (int) (scaled / 1_000L);
    long rem = scaled % 1_000L;
    return rem == 0L ? base : (rng.nextInt(1_000) < rem ? base + 1 : base);
  }

  private static void emitFixed(String[] keys, int qps, long tickMs, SplittableRandom rng, EventConsumer consumer) {
    long scaled = (long) qps * tickMs;
    int base = (int) (scaled / 1_000L);
    long rem = scaled % 1_000L;
    for (String key : keys) {
      int count = rem == 0L ? base : (rng.nextInt(1_000) < rem ? base + 1 : base);
      for (int i = 0; i < count; i++) {
        consumer.accept(key);
      }
    }
  }

  private static final class ZipfStream implements Stream {

    private final SplittableRandom rng;
    private final boolean[] seen;
    private final String[] keys;
    private final double[] cdf;
    private long distinctCount;

    ZipfStream(SplittableRandom rng, double skew) {
      this.rng = rng;
      this.seen = new boolean[ZIPF_KEY_SPACE];
      this.keys = keyPool("z:", ZIPF_KEY_SPACE);
      this.cdf = new double[ZIPF_KEY_SPACE];
      double sum = 0.0d;
      for (int i = 0; i < ZIPF_KEY_SPACE; i++) {
        sum += 1.0d / Math.pow(i + 1.0d, skew);
        cdf[i] = sum;
      }
      for (int i = 0; i < ZIPF_KEY_SPACE; i++) {
        cdf[i] /= sum;
      }
    }

    @Override
    public void emitTick(long elapsedMs, long tickMs, EventConsumer consumer) {
      int total = (int) (((long) ZIPF_TOTAL_QPS * tickMs) / 1_000L);
      for (int i = 0; i < total; i++) {
        int rank = sampleRank();
        if (!seen[rank]) {
          seen[rank] = true;
          distinctCount++;
        }
        consumer.accept(keys[rank]);
      }
    }

    @Override
    public long distinctKeysSeen() {
      return distinctCount;
    }

    private int sampleRank() {
      double u = rng.nextDouble();
      int lo = 0;
      int hi = cdf.length - 1;
      while (lo < hi) {
        int mid = (lo + hi) >>> 1;
        if (cdf[mid] < u) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      return lo;
    }
  }

  private static final class FlashCrowdStream implements Stream {

    private final SplittableRandom rng;
    private final String[] bgWarmKeys;
    private final String[] bgHotKeys;
    private final String[] flashKeys;

    FlashCrowdStream(SplittableRandom rng) {
      this.rng = rng;
      this.flashKeys = keyPool("flash:", FLASH_KEY_COUNT);
      this.bgHotKeys = keyPool("bg-hot:", FLASH_BG_HOT_COUNT);
      this.bgWarmKeys = keyPool("bg-warm:", FLASH_BG_WARM_COUNT);
    }

    @Override
    public void emitTick(long elapsedMs, long tickMs, EventConsumer consumer) {
      int flashQps = elapsedMs >= FLASH_START_MS && elapsedMs < FLASH_END_MS ? FLASH_PEAK_QPS : FLASH_BASE_QPS;
      emitFixed(flashKeys, flashQps, tickMs, rng, consumer);
      emitFixed(bgHotKeys, 1_200, tickMs, rng, consumer);
      emitFixed(bgWarmKeys, 40, tickMs, rng, consumer);
    }

    @Override
    public long distinctKeysSeen() {
      return FLASH_KEY_COUNT + FLASH_BG_HOT_COUNT + FLASH_BG_WARM_COUNT;
    }
  }

  private static final class ColdKeyFloodStream implements Stream {

    private final String[] hotKeys = keyPool("hot:", FLOOD_HOT_KEYS);
    private long coldSequence;

    @Override
    public void emitTick(long elapsedMs, long tickMs, EventConsumer consumer) {
      int coldEvents = (int) (((long) FLOOD_COLD_QPS * tickMs) / 1_000L);
      for (int i = 0; i < coldEvents; i++) {
        consumer.accept("cold:" + coldSequence++);
      }
      int hotPerKey = (int) (((long) FLOOD_HOT_QPS * tickMs) / 1_000L);
      for (String key : hotKeys) {
        for (int i = 0; i < hotPerKey; i++) {
          consumer.accept(key);
        }
      }
    }

    @Override
    public long distinctKeysSeen() {
      return coldSequence + FLOOD_HOT_KEYS;
    }
  }

  private static final class BimodalDriftStream implements Stream {

    private final SplittableRandom rng;
    private final String[] warmKeys;
    private final String[] setA;
    private final String[] setB;

    BimodalDriftStream(SplittableRandom rng) {
      this.rng = rng;
      this.setA = keyPool("setA:", DRIFT_SET_SIZE);
      this.setB = keyPool("setB:", DRIFT_SET_SIZE);
      this.warmKeys = keyPool("warm:", DRIFT_WARM_COUNT);
    }

    @Override
    public void emitTick(long elapsedMs, long tickMs, EventConsumer consumer) {
      boolean aHot = ((elapsedMs / DRIFT_EPOCH_MS) & 1L) == 0L;
      emitFixed(setA, aHot ? DRIFT_HOT_QPS : DRIFT_COLD_QPS, tickMs, rng, consumer);
      emitFixed(setB, aHot ? DRIFT_COLD_QPS : DRIFT_HOT_QPS, tickMs, rng, consumer);
      emitFixed(warmKeys, DRIFT_WARM_QPS, tickMs, rng, consumer);
    }

    @Override
    public long distinctKeysSeen() {
      return 2L * DRIFT_SET_SIZE + DRIFT_WARM_COUNT;
    }
  }

  private static final class PrefixStormStream implements Stream {

    private final SplittableRandom rng;
    private final String[] dominantKeys;
    private final String[] elevatedKeys;
    private final String[] lowKeys;
    private int lowCursor;

    PrefixStormStream(SplittableRandom rng) {
      this.rng = rng;
      this.dominantKeys = keyPool("storm:dom:", STORM_DOMINANT_COUNT);
      this.elevatedKeys = keyPool("storm:elev:", STORM_ELEVATED_COUNT);
      this.lowKeys = keyPool("storm:low:", STORM_LOW_COUNT);
    }

    @Override
    public void emitTick(long elapsedMs, long tickMs, EventConsumer consumer) {
      emitFixed(dominantKeys, STORM_DOMINANT_QPS, tickMs, rng, consumer);
      emitFixed(elevatedKeys, STORM_ELEVATED_QPS, tickMs, rng, consumer);
      int lowEvents = eventsForTick(STORM_LOW_TOTAL_QPS, tickMs, rng);
      for (int i = 0; i < lowEvents; i++) {
        consumer.accept(lowKeys[lowCursor]);
        if (++lowCursor == lowKeys.length) {
          lowCursor = 0;
        }
      }
    }

    @Override
    public long distinctKeysSeen() {
      return STORM_DOMINANT_COUNT + STORM_ELEVATED_COUNT + STORM_LOW_COUNT;
    }
  }

  private static final class SurgeSpikeStream implements Stream {

    private final SplittableRandom rng;
    private final String[] steadyKeys;
    private final String[] coldBgKeys;
    private final String[] spikeKeys;

    SurgeSpikeStream(SplittableRandom rng) {
      this.rng = rng;
      this.steadyKeys = keyPool("steady:", SURGE_STEADY_COUNT);
      this.spikeKeys = keyPool("spike:", SURGE_SPIKE_COUNT);
      this.coldBgKeys = keyPool("cold-bg:", SURGE_COLD_BG_COUNT);
    }

    @Override
    public void emitTick(long elapsedMs, long tickMs, EventConsumer consumer) {
      int spikeQps =
        elapsedMs >= SURGE_START_MS && elapsedMs < SURGE_END_MS ? SURGE_SPIKE_PEAK_QPS : SURGE_SPIKE_BASE_QPS;
      emitFixed(steadyKeys, SURGE_STEADY_QPS, tickMs, rng, consumer);
      emitFixed(spikeKeys, spikeQps, tickMs, rng, consumer);
      emitFixed(coldBgKeys, SURGE_COLD_BG_QPS, tickMs, rng, consumer);
    }

    @Override
    public long distinctKeysSeen() {
      return SURGE_STEADY_COUNT + SURGE_SPIKE_COUNT + SURGE_COLD_BG_COUNT;
    }
  }
}
