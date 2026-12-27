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
import io.github.hyshmily.zeta.benchmark.accuracy.PipelineReplayHarness.ScenarioResult;
import io.github.hyshmily.zeta.benchmark.accuracy.WorkloadGenerator.ScenarioSpec;
import io.github.hyshmily.zeta.worker.config.DetectionSettings;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * CLI entry point running Zeta's offline detection accuracy suite and printing a reproducible
 * Markdown report with environment metadata, scenario configuration, and measured results.
 *
 * <p>Run via {@code scripts/run_accuracy_audit.py} or directly:
 * <pre>
 *   java -cp benchmark/target/benchmarks.jar io.github.hyshmily.zeta.benchmark.accuracy.DetectionAccuracyAudit \
 *     --seed 20260101 --scenarios zipf-0.8,cold-key-flood
 * </pre>
 */
public final class DetectionAccuracyAudit {

  private static final long DEFAULT_SEED = 2026_01_01L;

  private record Options(long seed, Set<String> scenarios) {}

  private DetectionAccuracyAudit() {}

  public static void main(String[] args) {
    Options options = parseArgs(args);
    List<ScenarioSpec> selected = selectScenarios(options.scenarios());
    printHeader(options.seed(), selected);

    List<ScenarioResult> results = new ArrayList<>(selected.size());
    for (ScenarioSpec spec : selected) {
      results.add(PipelineReplayHarness.run(spec, options.seed()));
    }

    printResultsTable(results);
    printDiagnosticsTable(results);
    printScenarioSetupTable(results);
    printNotes();
  }

  private static Options parseArgs(String[] args) {
    long seed = DEFAULT_SEED;
    Set<String> scenarios = new LinkedHashSet<>();
    for (int i = 0; i < args.length; i++) {
      String arg = args[i];
      if ("--seed".equals(arg)) {
        if (i + 1 >= args.length) {
          throw new IllegalArgumentException("Missing value for --seed");
        }
        seed = Long.parseLong(args[++i]);
      } else if ("--scenarios".equals(arg)) {
        if (i + 1 >= args.length) {
          throw new IllegalArgumentException("Missing value for --scenarios");
        }
        Arrays.stream(args[++i].split(","))
          .map(String::trim)
          .filter(s -> !s.isEmpty())
          .forEach(scenarios::add);
      } else {
        throw new IllegalArgumentException("Unknown argument: " + arg);
      }
    }
    return new Options(seed, scenarios);
  }

  private static List<ScenarioSpec> selectScenarios(Set<String> requested) {
    List<ScenarioSpec> all = WorkloadGenerator.allScenarios();
    if (requested.isEmpty()) {
      return all;
    }
    Set<String> known = all.stream().map(ScenarioSpec::name).collect(Collectors.toSet());
    for (String name : requested) {
      if (!known.contains(name)) {
        throw new IllegalArgumentException("Unknown scenario '" + name + "'; known: " + known);
      }
    }
    return all
      .stream()
      .filter(spec -> requested.contains(spec.name()))
      .toList();
  }

  private static void printHeader(long seed, List<ScenarioSpec> selected) {
    WindowGeometry defaultGeo = WindowGeometry.of(
      WorkloadGenerator.DEFAULT_WINDOW_MS,
      DetectionSettings.INTERNAL_SLICES
    );
    String gc = ManagementFactory.getGarbageCollectorMXBeans()
      .stream()
      .map(GarbageCollectorMXBean::getName)
      .collect(Collectors.joining(", "));
    long maxHeapMiB = Runtime.getRuntime().maxMemory() / (1024L * 1024L);

    System.out.println("### Environment & Harness Setup");
    System.out.println();
    System.out.printf(
      "- OS: `%s %s` (`%s`)%n",
      System.getProperty("os.name"),
      System.getProperty("os.version"),
      System.getProperty("os.arch")
    );
    System.out.printf("- CPU Cores: `%d`%n", Runtime.getRuntime().availableProcessors());
    System.out.printf(
      "- JVM: `%s` (`%s`, `%s`)%n",
      System.getProperty("java.version"),
      System.getProperty("java.vendor"),
      System.getProperty("java.vm.name")
    );
    System.out.printf("- GC: `%s`%n", gc);
    System.out.printf("- Max Heap: `%d MiB`%n", maxHeapMiB);
    System.out.printf("- Seed: `%d`%n", seed);
    System.out.printf("- Scenarios: `%d`%n", selected.size());
    System.out.printf(
      "- Window Geometry: `%d ms` configured -> `%d ms` effective (`%d` slices x `%d ms`)%n",
      defaultGeo.configuredMs(),
      defaultGeo.windowMs(),
      defaultGeo.alignedSlices(),
      defaultGeo.sliceMs()
    );
    System.out.printf(
      "- Cadence: tick=`%d ms`, reportInterval=`%d ms` (WaveCounter floor), oracleProbe=`%d ms`, fading=`500 ms`%n",
      WorkloadGenerator.DEFAULT_TICK_MS,
      WorkloadGenerator.DEFAULT_REPORT_INTERVAL_MS,
      WorkloadGenerator.DEFAULT_PROBE_INTERVAL_MS
    );
    System.out.printf(
      "- HeavyKeeper: `k=100, width=%d, depth=%d, decay=%.2f, minCount=10, windows=%d`%n",
      ZetaDetectorProperties.WIDTH,
      ZetaDetectorProperties.DEPTH,
      ZetaDetectorProperties.DECAY,
      ZetaDetectorProperties.SKETCH_WINDOW_COUNT
    );
    System.out.printf(
      "- JOL Object Sizes: `KeyWindow=%d B`, `HE=%d B`, `CHM.Node=32 B` (est.)%n",
      PipelineReplayHarness.keyWindowBytes(),
      PipelineReplayHarness.heBytes()
    );
    System.out.println();
  }

  private static void printResultsTable(List<ScenarioResult> results) {
    System.out.println("### Accuracy Results");
    System.out.println();
    System.out.println(
      "| Scenario | Precision | Recall | F1 | TTD P50/P95/P99 (ms) | TTC P50/P95 (ms) | False-HOT (fp/denom) | Peak Windows | Est. Worker Heap |"
    );
    System.out.println("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for (ScenarioResult r : results) {
      String falseHot =
        r.nonHotUniverse() == 0L
          ? "N/A"
          : String.format(
              Locale.ROOT,
              "%d/%d (%.4f%%)",
              r.falseHotKeys(),
              r.nonHotUniverse(),
              (100.0d * r.falseHotKeys()) / r.nonHotUniverse()
            );
      System.out.printf(
        Locale.ROOT,
        "| `%s` | %s | %s | %s | %s/%s/%s (n=%d) | %s/%s (n=%d) | %s | %d | %s |%n",
        r.spec().name(),
        fmtRatio(r.precision()),
        fmtRatio(r.recall()),
        fmtRatio(r.f1()),
        fmtMs(r.ttdP50Ms()),
        fmtMs(r.ttdP95Ms()),
        fmtMs(r.ttdP99Ms()),
        r.ttdSamples(),
        fmtMs(r.ttcP50Ms()),
        fmtMs(r.ttcP95Ms()),
        r.ttcSamples(),
        falseHot,
        r.peakTrackedWindows(),
        fmtBytes(r.estimatedWorkerHeapBytes())
      );
    }
    System.out.println();
  }

  private static void printDiagnosticsTable(List<ScenarioResult> results) {
    System.out.println("### Pipeline Diagnostics & Throughput");
    System.out.println();
    System.out.println(
      "| Scenario | Events | Wall (ms) | Events/s | HOT/COOL Decisions | True HOT Trans. | Rejected New | Stale/Cap Evict | Peak HOT | HK Size | Wave Drops |"
    );
    System.out.println("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for (ScenarioResult r : results) {
      System.out.printf(
        Locale.ROOT,
        "| `%s` | %d | %d | %.0f | %d / %d | %d | %d | %d / %d | %d | %d | %d |%n",
        r.spec().name(),
        r.totalEvents(),
        r.elapsedWallMs(),
        r.eventsPerSecond(),
        r.appHotDecisions(),
        r.appCoolDecisions(),
        r.trueHotTransitions(),
        r.rejectedNewKeys(),
        r.staleEvictions(),
        r.capacityEvictions(),
        r.peakHotKeys(),
        r.heavyKeeperTopKSize(),
        r.waveColdDrops()
      );
    }
    System.out.println();
  }

  private static void printScenarioSetupTable(List<ScenarioResult> results) {
    System.out.println("### Scenario Parameters");
    System.out.println();
    System.out.println(
      "| Scenario | Dur (s) | Rule (hot/cool/coolFor) | Share | Surge | MaxTracked | AdmitThr | Workload | False-HOT Denominator |"
    );
    System.out.println("| --- | ---: | --- | ---: | ---: | ---: | ---: | --- | --- |");
    for (ScenarioResult r : results) {
      ScenarioSpec s = r.spec();
      String rule = String.format(
        Locale.ROOT,
        "%s%d/%d/%ds",
        s.rulePrefix() != null ? s.rulePrefix() + "* " : "",
        s.hotQps(),
        s.coolQps(),
        s.coolForMs() / 1_000L
      );
      System.out.printf(
        Locale.ROOT,
        "| `%s` | %d | `%s` | %.2f | %.1f | %d | %d | %s | %s |%n",
        s.name(),
        s.durationMs() / 1_000L,
        rule,
        s.hotShare(),
        s.surgeRatio(),
        s.maxTrackedKeys(),
        r.admitThreshold(),
        s.description(),
        s.falseHotDenominator()
      );
    }
    System.out.println();
  }

  private static void printNotes() {
    System.out.println("### Measurement Notes");
    System.out.println();
    System.out.println(
      "- **Oracle semantics:** Exact per-key sliding-window sums over the same aligned `WindowGeometry` with no sampling, admission gate, cap, or sketch. " +
        "For `hot-share`, the oracle sums all keys matching the rule prefix. " +
        "For `surge-ratio`, the oracle tracks each key's completed-window EWMA baseline (`alpha=0.25`) and suppresses promotion in window 0 so steady keys are not labeled surges on cold start."
    );
    System.out.println(
      "- **Heap estimate formula:** `2 * admissionGateBlockBytes + peakTrackedWindows * (KeyWindow + long[2*slices] + 32) + peakHotKeys * (HE + 32)` (upper bound assuming every tracked window is inflated to a ring; excludes `String` keys and `RuleResolver` caches)."
    );
    System.out.println(
      "- **Virtual-time execution:** Single-JVM deterministic replay under `TimeSource.freeze(wallMs, monoMs)` with unthrottled `DecisionDispatcher` (`rate=100,000/s`, `burst=1,024`) and synchronous `WireCodec.encodeReport` / `decodeDecision` round-trips."
    );
    System.out.println();
  }

  private static String fmtRatio(double value) {
    return Double.isNaN(value) ? "N/A" : String.format(Locale.ROOT, "%.4f", value);
  }

  private static String fmtMs(long value) {
    return value < 0L ? "N/A" : Long.toString(value);
  }

  private static String fmtBytes(long bytes) {
    if (bytes >= 1024L * 1024L) {
      return String.format(Locale.ROOT, "%.2f MiB", bytes / (1024.0d * 1024.0d));
    }
    return String.format(Locale.ROOT, "%.1f KiB", bytes / 1024.0d);
  }
}
