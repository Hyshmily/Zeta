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

import com.sun.management.OperatingSystemMXBean;
import com.sun.management.ThreadMXBean;
import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;
import jdk.jfr.Configuration;
import jdk.jfr.Recording;

/**
 * Reproducible two-JVM loopback stress harness measuring a real {@link GrpcWorkerServer} under
 * persistent App downlink scaling, active broadcast fan-out (HOT/COOL decisions and cache-sync
 * invalidations), prefix-distribution waste accounting, and slow-consumer interference.
 *
 * <p>`--subscriptions wildcard` has every client subscribe to `*` and broadcasts all frames;
 * `--subscriptions prefix` makes each client subscribe to `svc{idx % prefixes}:` and routes
 * key-scoped frames through `SessionRegistry.sendKey`, exercising the production prefix path.
 * `--batch-linger-ms` selects the Worker `zeta.transport.batch-linger` window (default `2`, `0`
 * disables coalescing) for sweeps.
 *
 * <p>Run from the repository root after packaging {@code benchmark/}:
 *
 * <pre>
 *   java -cp benchmark/target/benchmarks.jar \
 *     io.github.hyshmily.zeta.benchmark.WorkerFanoutStressHarness \
 *     --suite all --worker-xmx 1g --client-xmx 2g --gc G1GC
 * </pre>
 */
public final class WorkerFanoutStressHarness {

  private static final int DEFAULT_SLOW_N = 500;
  private static final int DEFAULT_SLOW_M = 2_000;
  private static final int DEFAULT_SLOW_COUNT = 5;
  private static final int DEFAULT_PREFIXES = 10;
  private static final int CONNECT_BATCH_SIZE = 50;
  private static final int KEYS_PER_PREFIX = 100;
  private static final int CLIENT_PREFETCH = 4_096;
  private static final int CLIENT_REFILL = 2_048;
  private static final int DEFAULT_IDLE_MS = 2_000;
  private static final int DEFAULT_SETTLE_MS = 500;
  private static final int DEFAULT_WARMUP_MS = 1_000;
  private static final int DEFAULT_DURATION_MS = 3_000;
  private static final int DEFAULT_TAIL_WAIT_MS = 1_000;
  private static final long CONTROL_TIMEOUT_SECONDS = 120L;
  private static final String APP_NAME = "bench-app";
  private static final String WORKER_NODE_ID = "worker-01";
  private static final String INSTANCE_PREFIX = "bench-app-";
  private static final Executor DIRECT_EXECUTOR = Runnable::run;

  private static final int[] DEFAULT_IDLE_NS = { 100, 500, 1_000, 2_000 };
  private static final int[] DEFAULT_DECISION_NS = { 50, 200, 500, 1_000, 2_000 };
  private static final int[] DEFAULT_DECISION_MS = { 100, 500, 1_000, 5_000, 10_000 };
  private static final int[] DEFAULT_SYNC_NS = { 200, 500, 1_000, 2_000 };
  private static final int[] DEFAULT_SYNC_MS = { 500, 1_000, 5_000, 10_000 };

  private WorkerFanoutStressHarness() {}

  public static void main(String[] args) throws Exception {
    Config cfg = Config.parse(args);
    switch (cfg.role) {
      case "worker" -> runWorkerRole(cfg);
      case "clients" -> runClientsRole(cfg);
      case "coordinator" -> runCoordinator(cfg);
      default -> throw new IllegalArgumentException("Unknown --role: " + cfg.role);
    }
  }

  private static final class Config {

    String role = "coordinator";
    String suite = "all";
    String gc = "G1GC";
    String workerXmx = "1g";
    String clientXmx = "2g";
    String workerHost = "127.0.0.1";
    String jfrPath = "";
    String jsonOut = "";
    int workerPort = 0;
    int idleMs = DEFAULT_IDLE_MS;
    int warmupMs = DEFAULT_WARMUP_MS;
    int durationMs = DEFAULT_DURATION_MS;
    int tailWaitMs = DEFAULT_TAIL_WAIT_MS;
    int prefixes = DEFAULT_PREFIXES;
    int batchLingerMs = (int) TransportProperties.DEFAULT_BATCH_LINGER.toMillis();
    String subscriptions = "wildcard";
    int slowN = DEFAULT_SLOW_N;
    int slowM = DEFAULT_SLOW_M;
    int slowCount = DEFAULT_SLOW_COUNT;
    int emitterThreads = 1;
    int jfrN = 1_000;
    int jfrM = 5_000;
    int[] idleNs = DEFAULT_IDLE_NS;
    int[] decisionNs = DEFAULT_DECISION_NS;
    int[] decisionMs = DEFAULT_DECISION_MS;
    int[] syncNs = DEFAULT_SYNC_NS;
    int[] syncMs = DEFAULT_SYNC_MS;

    static Config parse(String[] args) {
      Config cfg = new Config();
      for (int i = 0; i < args.length; i++) {
        String key = args[i];
        switch (key) {
          case "--role" -> cfg.role = nextValue(args, ++i, key);
          case "--suite" -> cfg.suite = nextValue(args, ++i, key);
          case "--gc" -> cfg.gc = nextValue(args, ++i, key);
          case "--worker-xmx" -> cfg.workerXmx = nextValue(args, ++i, key);
          case "--client-xmx" -> cfg.clientXmx = nextValue(args, ++i, key);
          case "--worker-host" -> cfg.workerHost = nextValue(args, ++i, key);
          case "--worker-port" -> cfg.workerPort = Integer.parseInt(nextValue(args, ++i, key));
          case "--idle-ms" -> cfg.idleMs = Integer.parseInt(nextValue(args, ++i, key));
          case "--warmup-ms" -> cfg.warmupMs = Integer.parseInt(nextValue(args, ++i, key));
          case "--duration-ms" -> cfg.durationMs = Integer.parseInt(nextValue(args, ++i, key));
          case "--tail-wait-ms" -> cfg.tailWaitMs = Integer.parseInt(nextValue(args, ++i, key));
          case "--prefixes" -> cfg.prefixes = Integer.parseInt(nextValue(args, ++i, key));
          case "--batch-linger-ms" -> cfg.batchLingerMs = Integer.parseInt(nextValue(args, ++i, key));
          case "--subscriptions" -> cfg.subscriptions = nextValue(args, ++i, key);
          case "--idle-n" -> cfg.idleNs = parseIntList(nextValue(args, ++i, key));
          case "--decision-n" -> cfg.decisionNs = parseIntList(nextValue(args, ++i, key));
          case "--decision-m" -> cfg.decisionMs = parseIntList(nextValue(args, ++i, key));
          case "--sync-n" -> cfg.syncNs = parseIntList(nextValue(args, ++i, key));
          case "--sync-m" -> cfg.syncMs = parseIntList(nextValue(args, ++i, key));
          case "--slow-n" -> cfg.slowN = Integer.parseInt(nextValue(args, ++i, key));
          case "--slow-m" -> cfg.slowM = Integer.parseInt(nextValue(args, ++i, key));
          case "--slow-count" -> cfg.slowCount = Integer.parseInt(nextValue(args, ++i, key));
          case "--emitter-threads" -> cfg.emitterThreads = Integer.parseInt(nextValue(args, ++i, key));
          case "--jfr" -> cfg.jfrPath = nextValue(args, ++i, key);
          case "--jfr-n" -> cfg.jfrN = Integer.parseInt(nextValue(args, ++i, key));
          case "--jfr-m" -> cfg.jfrM = Integer.parseInt(nextValue(args, ++i, key));
          case "--json-out" -> cfg.jsonOut = nextValue(args, ++i, key);
          default -> throw new IllegalArgumentException("Unknown argument: " + key);
        }
      }
      return cfg;
    }

    private static String nextValue(String[] args, int idx, String flag) {
      if (idx >= args.length) {
        throw new IllegalArgumentException("Missing value for " + flag);
      }
      return args[idx];
    }

    private static int[] parseIntList(String raw) {
      String[] parts = raw.split(",");
      int[] out = new int[parts.length];
      for (int i = 0; i < parts.length; i++) {
        out[i] = Integer.parseInt(parts[i].trim());
      }
      return out;
    }
  }

  private static void runCoordinator(Config cfg) throws Exception {
    printEnvironment(cfg);
    List<String> suites = resolveSuites(cfg.suite);
    StringBuilder jsonRecords = new StringBuilder();
    jsonRecords.append('[');
    boolean firstJson = true;

    if (suites.contains("idle")) {
      System.out.println("\n## 1. Idle Connection Scaling (M = 0)\n");
      System.out.println(
        "| N | Connect ms | Live | Heap Used (MiB) | Heap Committed (MiB) | Direct Used (MiB) | Direct Cap (MiB) | Direct Buffers | Threads | Peak Threads | CPU Cores | CPU % | GC # | GC ms |"
      );
      System.out.println("| --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: |");
      try (WorkerProc worker = WorkerProc.start(cfg); ClientProc clients = ClientProc.start(cfg, worker.grpcPort)) {
        for (int n : cfg.idleNs) {
          long connectMs = clients.connect(n, cfg.prefixes, 0);
          Thread.sleep(DEFAULT_SETTLE_MS);
          worker.send("RESET");
          Thread.sleep(cfg.idleMs);
          Map<String, String> w = worker.snap();
          Map<String, String> c = clients.snap();
          System.out.printf(
            Locale.ROOT,
            "| %d | %d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |%n",
            n,
            connectMs,
            w.get("live"),
            w.get("heapUsedMiB"),
            w.get("heapCommMiB"),
            w.get("directUsedMiB"),
            w.get("directCapMiB"),
            w.get("directCount"),
            w.get("threads"),
            w.get("peakThreads"),
            w.get("cpuCores"),
            w.get("cpuPct"),
            w.get("gcCount"),
            w.get("gcMs")
          );
          firstJson = appendJson(jsonRecords, firstJson, "idle", n, 0, "idle", 0, 1, w, c, Map.of());
        }
      }
    }

    if (suites.contains("decision")) {
      System.out.println(
        "\n## 2. Active Broadcast Fan-out Matrix: Decision Frames (HOT/COOL 50/50, 1 emitter thread, P=" +
          cfg.prefixes +
          ")\n"
      );
      printActiveHeader();
      try (WorkerProc worker = WorkerProc.start(cfg); ClientProc clients = ClientProc.start(cfg, worker.grpcPort)) {
        for (int n : cfg.decisionNs) {
          clients.connect(n, cfg.prefixes, 0);
          for (int m : cfg.decisionMs) {
            RowResult row = runActivePoint(worker, clients, "decision", n, m, cfg, cfg.emitterThreads, 0, "uniform");
            printActiveRow(row);
            firstJson = appendJson(
              jsonRecords,
              firstJson,
              "decision",
              n,
              m,
              "uniform",
              0,
              cfg.emitterThreads,
              row.w,
              row.c,
              row.extra
            );
          }
        }
      }
    }

    if (suites.contains("sync")) {
      System.out.println(
        "\n## 3. Active Broadcast Fan-out Matrix: Cache-Sync INVALIDATE (exclude=rotating N, P=" + cfg.prefixes + ")\n"
      );
      printActiveHeader();
      try (WorkerProc worker = WorkerProc.start(cfg); ClientProc clients = ClientProc.start(cfg, worker.grpcPort)) {
        for (int n : cfg.syncNs) {
          clients.connect(n, cfg.prefixes, 0);
          for (int m : cfg.syncMs) {
            RowResult row = runActivePoint(worker, clients, "sync", n, m, cfg, cfg.emitterThreads, n, "uniform");
            printActiveRow(row);
            firstJson = appendJson(
              jsonRecords,
              firstJson,
              "sync",
              n,
              m,
              "uniform",
              n,
              cfg.emitterThreads,
              row.w,
              row.c,
              row.extra
            );
          }
        }
      }
    }

    if (suites.contains("sync-exclude")) {
      System.out.println("\n## 4. Sync Exclude-Spread & Emitter-Thread Ablation (N=1000, M=5000)\n");
      printActiveHeader();
      try (WorkerProc worker = WorkerProc.start(cfg); ClientProc clients = ClientProc.start(cfg, worker.grpcPort)) {
        clients.connect(1_000, cfg.prefixes, 0);
        int[][] cases = {
          { 0, 1 },
          { 1, 1 },
          { 1_000, 1 },
          { 1_000, 4 },
        };
        for (int[] spec : cases) {
          RowResult row = runActivePoint(worker, clients, "sync", 1_000, 5_000, cfg, spec[1], spec[0], "uniform");
          printActiveRow(row);
          firstJson = appendJson(
            jsonRecords,
            firstJson,
            "sync-exclude",
            1_000,
            5_000,
            "uniform",
            spec[0],
            spec[1],
            row.w,
            row.c,
            row.extra
          );
        }
      }
    }

    if (suites.contains("slow")) {
      System.out.println(
        "\n## 5. Slow-Consumer Interference (Decision Frames, N=" +
          cfg.slowN +
          ", M=" +
          cfg.slowM +
          ", stalled=" +
          cfg.slowCount +
          ")\n"
      );
      printActiveHeader();
      for (int slow : new int[] { 0, cfg.slowCount }) {
        try (WorkerProc worker = WorkerProc.start(cfg); ClientProc clients = ClientProc.start(cfg, worker.grpcPort)) {
          clients.connect(cfg.slowN, cfg.prefixes, slow);
          RowResult row = runActivePoint(
            worker,
            clients,
            "decision",
            cfg.slowN,
            cfg.slowM,
            cfg,
            cfg.emitterThreads,
            0,
            "uniform"
          );
          printActiveRow(row);
          firstJson = appendJson(
            jsonRecords,
            firstJson,
            slow == 0 ? "slow-control" : "slow-" + slow,
            cfg.slowN,
            cfg.slowM,
            "uniform",
            0,
            cfg.emitterThreads,
            row.w,
            row.c,
            row.extra
          );
        }
      }
    }

    if (suites.contains("skew")) {
      System.out.println(
        "\n## 6. Key-Prefix Skew Check (Decision Frames, N=500, M=5000, P=" +
          cfg.prefixes +
          ": uniform vs 50/50 Zipf-like)\n"
      );
      printActiveHeader();
      try (WorkerProc worker = WorkerProc.start(cfg); ClientProc clients = ClientProc.start(cfg, worker.grpcPort)) {
        clients.connect(500, cfg.prefixes, 0);
        for (String dist : new String[] { "uniform", "hotprefix50" }) {
          RowResult row = runActivePoint(worker, clients, "decision", 500, 5_000, cfg, cfg.emitterThreads, 0, dist);
          printActiveRow(row);
          firstJson = appendJson(
            jsonRecords,
            firstJson,
            "skew-" + dist,
            500,
            5_000,
            dist,
            0,
            cfg.emitterThreads,
            row.w,
            row.c,
            row.extra
          );
        }
      }
    }

    if (suites.contains("jfr")) {
      String path = cfg.jfrPath.isEmpty() ? "worker-fanout.jfr" : cfg.jfrPath;
      System.out.println(
        "\n## JFR Capture (Decision Frames, N=" + cfg.jfrN + ", M=" + cfg.jfrM + " -> " + path + ")\n"
      );
      printActiveHeader();
      try (WorkerProc worker = WorkerProc.start(cfg); ClientProc clients = ClientProc.start(cfg, worker.grpcPort)) {
        clients.connect(cfg.jfrN, cfg.prefixes, 0);
        worker.send("JFR_START " + Path.of(path).toAbsolutePath());
        RowResult row = runActivePoint(
          worker,
          clients,
          "decision",
          cfg.jfrN,
          cfg.jfrM,
          cfg,
          cfg.emitterThreads,
          0,
          "uniform"
        );
        worker.send("JFR_STOP");
        printActiveRow(row);
      }
    }

    jsonRecords.append(']');
    if (!cfg.jsonOut.isEmpty()) {
      Path out = Path.of(cfg.jsonOut);
      if (out.getParent() != null) {
        Files.createDirectories(out.getParent());
      }
      Files.writeString(out, jsonRecords.toString(), StandardCharsets.UTF_8);
      System.out.println("\nWrote JSON summary to " + out.toAbsolutePath());
    }
  }

  private static List<String> resolveSuites(String raw) {
    if ("all".equals(raw)) {
      return List.of("idle", "decision", "sync", "sync-exclude", "slow", "skew");
    }
    List<String> list = new ArrayList<>();
    for (String part : raw.split(",")) {
      String trimmed = part.trim();
      if (!trimmed.isEmpty()) {
        list.add(trimmed);
      }
    }
    return list;
  }

  private record RowResult(
    String label,
    int n,
    int m,
    Map<String, String> w,
    Map<String, String> c,
    Map<String, String> extra
  ) {}

  private static RowResult runActivePoint(
    WorkerProc worker,
    ClientProc clients,
    String kind,
    int n,
    int m,
    Config cfg,
    int emitters,
    int excludeSpread,
    String dist
  ) throws IOException, InterruptedException {
    if (cfg.warmupMs > 0) {
      clients.send("RESET " + cfg.prefixes + " false");
      worker.send(
        String.format(
          Locale.ROOT,
          "BURST %s %d %d %d %d %d %s",
          kind,
          m,
          cfg.warmupMs,
          cfg.prefixes,
          emitters,
          excludeSpread,
          dist
        )
      );
      waitDrain(clients, cfg.prefixes, 300);
    }

    clients.send("RESET " + cfg.prefixes + " true");
    worker.send("RESET");
    long wallStart = System.nanoTime();
    worker.send(
      String.format(
        Locale.ROOT,
        "BURST %s %d %d %d %d %d %s",
        kind,
        m,
        cfg.durationMs,
        cfg.prefixes,
        emitters,
        excludeSpread,
        dist
      )
    );
    long wallMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - wallStart));
    Map<String, String> c = clients.snap();
    Map<String, String> w = worker.snap();

    long tailBefore = parseLong(c, "innerFrames");
    long tailFrames = waitDrain(clients, cfg.prefixes, cfg.tailWaitMs) - tailBefore;
    long droppedAfterDrain = parseLong(worker.snap(), "droppedTotal") - parseLong(w, "droppedStart");

    double secs = wallMs / 1000.0;
    double emitRate = parseLong(w, "emitCount") / secs;
    double targetTotal = n * (double) m;
    double innerRate = parseLong(c, "innerFrames") / secs;
    double outerRate = parseLong(c, "outerFrames") / secs;
    long matched = parseLong(c, "matched");
    long wasted = parseLong(c, "wasted");
    double wastedPct = matched + wasted == 0 ? 0.0 : (100.0 * wasted) / (matched + wasted);
    double wireMiBps = parseLong(c, "wireBytes") / (1024.0 * 1024.0) / secs;
    double bytesPerEvent =
      parseLong(c, "innerFrames") == 0 ? 0.0 : parseLong(c, "wireBytes") / (double) parseLong(c, "innerFrames");

    Map<String, String> extra = new LinkedHashMap<>();
    extra.put("wallMs", Long.toString(wallMs));
    extra.put("emitRate", String.format(Locale.ROOT, "%.0f", emitRate));
    extra.put("targetTotal", String.format(Locale.ROOT, "%.0f", targetTotal));
    extra.put("innerRate", String.format(Locale.ROOT, "%.0f", innerRate));
    extra.put("outerRate", String.format(Locale.ROOT, "%.0f", outerRate));
    extra.put(
      "deliveryPct",
      String.format(Locale.ROOT, "%.1f", targetTotal == 0 ? 0.0 : (100.0 * innerRate) / targetTotal)
    );
    extra.put("tailFrames", Long.toString(Math.max(0L, tailFrames)));
    extra.put("droppedAfterDrain", Long.toString(Math.max(0L, droppedAfterDrain)));
    extra.put("wastedPct", String.format(Locale.ROOT, "%.1f", wastedPct));
    extra.put("wireMiBps", String.format(Locale.ROOT, "%.1f", wireMiBps));
    extra.put("bytesPerEvent", String.format(Locale.ROOT, "%.1f", bytesPerEvent));

    String label =
      kind +
      (excludeSpread > 0 ? "(ex=" + excludeSpread + ",e=" + emitters + ")" : "(e=" + emitters + ")") +
      (dist.equals("uniform") ? "" : ":" + dist);
    return new RowResult(label, n, m, w, c, extra);
  }

  private static long waitDrain(ClientProc clients, int prefixes, int maxWaitMs)
    throws IOException, InterruptedException
  {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(maxWaitMs);
    long last = parseLong(clients.snap(), "innerFrames");
    int stable = 0;
    while (System.nanoTime() < deadline && stable < 2) {
      Thread.sleep(100);
      long cur = parseLong(clients.snap(), "innerFrames");
      if (cur == last) {
        stable++;
      } else {
        stable = 0;
        last = cur;
      }
    }
    return last;
  }

  private static void printEnvironment(Config cfg) {
    TransportProperties props = new TransportProperties();
    props.setBatchLinger(Duration.ofMillis(cfg.batchLingerMs));
    TransportTuning tuning = TransportTuning.of(props);
    System.out.println("# Zeta Single-Worker Fan-out Stress Harness");
    System.out.println();
    System.out.println("- Timestamp UTC: `" + Instant.now() + "`");
    System.out.println(
      "- OS: `" +
        System.getProperty("os.name") +
        " " +
        System.getProperty("os.version") +
        " (" +
        System.getProperty("os.arch") +
        ")`"
    );
    System.out.println(
      "- JVM: `" + System.getProperty("java.vm.name") + " " + System.getProperty("java.runtime.version") + "`"
    );
    System.out.println("- Logical CPUs: `" + Runtime.getRuntime().availableProcessors() + "`");
    System.out.println("- Worker JVM flags: `-Xmx" + cfg.workerXmx + " -XX:+Use" + cfg.gc + "`");
    System.out.println("- Client JVM flags: `-Xmx" + cfg.clientXmx + " -XX:+Use" + cfg.gc + "`");
    System.out.println(
      "- TransportTuning (defaults): `maxFrame=" +
        tuning.maxInboundMessageBytes() +
        "B, outboundCap=" +
        tuning.outboundCapacity() +
        ", syncQueueBytes=" +
        tuning.outboundQueueBytes() +
        "B, flowControlWindow=" +
        tuning.flowControlWindowBytes() +
        "B, keepAlive=" +
        tuning.keepAliveMillis() +
        "ms, batchLinger=" +
        tuning.batchLingerMillis() +
        "ms, subscriptions=" +
        cfg.subscriptions +
        "`"
    );
    System.out.println(
      "- Timing: `warmup=" +
        cfg.warmupMs +
        "ms, duration=" +
        cfg.durationMs +
        "ms, tailWait=" +
        cfg.tailWaitMs +
        "ms, prefixes=" +
        cfg.prefixes +
        ", clientPrefetch=" +
        CLIENT_PREFETCH +
        "`"
    );
  }

  private static void printActiveHeader() {
    System.out.println(
      "| Mode | N | Target M | Emit/s | Target N*M/s | Deliv/s | Deliv% | Outer/s | AvgBatch | MaxBatch | B[1/2-4/5-16/17-32] | Wire MiB/s | B/ev | Drop | Tail | Lat p50/p95/p99/max (us) | Emit p50/p99 (us) | W-CPU cores (fanout/drain/netty/emit/other) | W-Alloc MiB/s | W-Heap MiB | W-Direct MiB | W-GC #/ms | C-CPU cores | Waste% |"
    );
    System.out.println(
      "| --- | --: | --: | --: | --: | --: | --: | --: | --: | --: | --- | --: | --: | --: | --: | --- | --- | --- | --: | --: | --: | --- | --: | --: |"
    );
  }

  private static void printActiveRow(RowResult r) {
    Map<String, String> w = r.w;
    Map<String, String> c = r.c;
    Map<String, String> x = r.extra;
    String batchDist = c.get("b1") + "/" + c.get("b2_4") + "/" + c.get("b5_16") + "/" + c.get("b17_32");
    String lat = c.get("latP50Us") + "/" + c.get("latP95Us") + "/" + c.get("latP99Us") + "/" + c.get("latMaxUs");
    String emitLat = w.get("emitP50Us") + "/" + w.get("emitP99Us");
    String cpuBreak =
      w.get("cpuCores") +
      " (" +
      w.get("tgFanout") +
      "/" +
      w.get("tgDrain") +
      "/" +
      w.get("tgNetty") +
      "/" +
      w.get("tgEmit") +
      "/" +
      w.get("tgOther") +
      ")";
    System.out.printf(
      Locale.ROOT,
      "| %s | %d | %d | %s | %s | %s | %s%% | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s/%s | %s | %s%% |%n",
      r.label,
      r.n,
      r.m,
      x.get("emitRate"),
      x.get("targetTotal"),
      x.get("innerRate"),
      x.get("deliveryPct"),
      x.get("outerRate"),
      c.get("avgBatch"),
      c.get("maxBatch"),
      batchDist,
      x.get("wireMiBps"),
      x.get("bytesPerEvent"),
      w.get("droppedDelta"),
      x.get("tailFrames"),
      lat,
      emitLat,
      cpuBreak,
      w.get("allocMiBps"),
      w.get("heapUsedMiB"),
      w.get("directUsedMiB"),
      w.get("gcCount"),
      w.get("gcMs"),
      c.get("clientCpuCores"),
      x.get("wastedPct")
    );
  }

  private static boolean appendJson(
    StringBuilder out,
    boolean first,
    String suite,
    int n,
    int m,
    String dist,
    int excludeSpread,
    int emitters,
    Map<String, String> w,
    Map<String, String> c,
    Map<String, String> x
  ) {
    if (!first) {
      out.append(',');
    }
    out.append("{\"suite\":\"").append(suite).append("\",\"n\":").append(n).append(",\"m\":").append(m);
    out
      .append(",\"dist\":\"")
      .append(dist)
      .append("\",\"excludeSpread\":")
      .append(excludeSpread)
      .append(",\"emitters\":")
      .append(emitters);
    out
      .append(",\"worker\":")
      .append(mapToJson(w))
      .append(",\"clients\":")
      .append(mapToJson(c))
      .append(",\"derived\":")
      .append(mapToJson(x))
      .append('}');
    return false;
  }

  private static String mapToJson(Map<String, String> map) {
    StringBuilder sb = new StringBuilder("{");
    boolean first = true;
    for (Map.Entry<String, String> entry : map.entrySet()) {
      if (!first) {
        sb.append(',');
      }
      first = false;
      sb.append('"').append(entry.getKey()).append("\":\"").append(entry.getValue()).append('"');
    }
    return sb.append('}').toString();
  }

  private static long parseLong(Map<String, String> map, String key) {
    String value = map.get(key);
    return value == null ? 0L : Long.parseLong(value);
  }

  // ==================== Child Process Launchers ====================

  private static List<String> childJvmArgs(String xmx, String gc, String... appArgs) {
    String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    String cp = System.getProperty("java.class.path");
    List<String> cmd = new ArrayList<>();
    cmd.add(javaBin);
    cmd.add("-Xmx" + xmx);
    cmd.add("-XX:+Use" + gc);
    cmd.add("-cp");
    cmd.add(cp);
    cmd.add(WorkerFanoutStressHarness.class.getName());
    cmd.addAll(Arrays.asList(appArgs));
    return cmd;
  }

  private static final class WorkerProc implements AutoCloseable {

    private final Process process;
    private final Socket socket;
    private final BufferedReader in;
    private final PrintWriter out;
    final int grpcPort;

    private WorkerProc(Process process, Socket socket, BufferedReader in, PrintWriter out, int grpcPort) {
      this.process = process;
      this.socket = socket;
      this.in = in;
      this.out = out;
      this.grpcPort = grpcPort;
    }

    static WorkerProc start(Config cfg) throws IOException {
      ProcessBuilder pb = new ProcessBuilder(
        childJvmArgs(
          cfg.workerXmx,
          cfg.gc,
          "--role",
          "worker",
          "--worker-port",
          "0",
          "--prefixes",
          Integer.toString(cfg.prefixes),
          "--batch-linger-ms",
          Integer.toString(cfg.batchLingerMs),
          "--subscriptions",
          cfg.subscriptions
        )
      );
      pb.redirectError(ProcessBuilder.Redirect.INHERIT);
      Process proc = pb.start();
      BufferedReader procOut = new BufferedReader(new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8));
      String ready = readReadyLine(procOut, proc, "Worker");
      String[] parts = ready.split(" ");
      int grpcPort = Integer.parseInt(parts[1]);
      int ctrlPort = Integer.parseInt(parts[2]);
      Socket sock = new Socket(InetAddress.getLoopbackAddress(), ctrlPort);
      sock.setSoTimeout((int) TimeUnit.SECONDS.toMillis(CONTROL_TIMEOUT_SECONDS));
      BufferedReader in = new BufferedReader(new InputStreamReader(sock.getInputStream(), StandardCharsets.UTF_8));
      PrintWriter out = new PrintWriter(
        new BufferedWriter(new OutputStreamWriter(sock.getOutputStream(), StandardCharsets.UTF_8)),
        true
      );
      return new WorkerProc(proc, sock, in, out, grpcPort);
    }

    String send(String cmd) throws IOException {
      out.println(cmd);
      String line = in.readLine();
      if (line == null) {
        throw new IOException("Worker control channel closed on command: " + cmd);
      }
      if (line.startsWith("ERR ")) {
        throw new IllegalStateException("Worker error on '" + cmd + "': " + line);
      }
      return line;
    }

    Map<String, String> snap() throws IOException {
      return parseKv(send("SNAP"));
    }

    @Override
    public void close() {
      try {
        out.println("QUIT");
      } catch (Exception ignored) {}
      try {
        socket.close();
      } catch (IOException ignored) {}
      try {
        if (!process.waitFor(5, TimeUnit.SECONDS)) {
          process.destroyForcibly();
        }
      } catch (InterruptedException e) {
        process.destroyForcibly();
        Thread.currentThread().interrupt();
      }
    }
  }

  private static final class ClientProc implements AutoCloseable {

    private final Process process;
    private final Socket socket;
    private final BufferedReader in;
    private final PrintWriter out;

    private ClientProc(Process process, Socket socket, BufferedReader in, PrintWriter out) {
      this.process = process;
      this.socket = socket;
      this.in = in;
      this.out = out;
    }

    static ClientProc start(Config cfg, int workerPort) throws IOException {
      ProcessBuilder pb = new ProcessBuilder(
        childJvmArgs(
          cfg.clientXmx,
          cfg.gc,
          "--role",
          "clients",
          "--worker-host",
          cfg.workerHost,
          "--worker-port",
          Integer.toString(workerPort),
          "--prefixes",
          Integer.toString(cfg.prefixes),
          "--subscriptions",
          cfg.subscriptions
        )
      );
      pb.redirectError(ProcessBuilder.Redirect.INHERIT);
      Process proc = pb.start();
      BufferedReader procOut = new BufferedReader(new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8));
      String ready = readReadyLine(procOut, proc, "Clients");
      int ctrlPort = Integer.parseInt(ready.split(" ")[1]);
      Socket sock = new Socket(InetAddress.getLoopbackAddress(), ctrlPort);
      sock.setSoTimeout((int) TimeUnit.SECONDS.toMillis(CONTROL_TIMEOUT_SECONDS));
      BufferedReader in = new BufferedReader(new InputStreamReader(sock.getInputStream(), StandardCharsets.UTF_8));
      PrintWriter out = new PrintWriter(
        new BufferedWriter(new OutputStreamWriter(sock.getOutputStream(), StandardCharsets.UTF_8)),
        true
      );
      return new ClientProc(proc, sock, in, out);
    }

    long connect(int n, int prefixes, int slowCount) throws IOException {
      String reply = send("CONNECT " + n + " " + prefixes + " " + slowCount);
      return Long.parseLong(parseKv(reply).get("connectMs"));
    }

    String send(String cmd) throws IOException {
      out.println(cmd);
      String line = in.readLine();
      if (line == null) {
        throw new IOException("Clients control channel closed on command: " + cmd);
      }
      if (line.startsWith("ERR ")) {
        throw new IllegalStateException("Clients error on '" + cmd + "': " + line);
      }
      return line;
    }

    Map<String, String> snap() throws IOException {
      return parseKv(send("SNAP"));
    }

    @Override
    public void close() {
      try {
        out.println("QUIT");
      } catch (Exception ignored) {}
      try {
        socket.close();
      } catch (IOException ignored) {}
      try {
        if (!process.waitFor(5, TimeUnit.SECONDS)) {
          process.destroyForcibly();
        }
      } catch (InterruptedException e) {
        process.destroyForcibly();
        Thread.currentThread().interrupt();
      }
    }
  }

  private static String readReadyLine(BufferedReader procOut, Process proc, String label) throws IOException {
    String line;
    while ((line = procOut.readLine()) != null) {
      if (line.startsWith("READY ")) {
        Thread drain = new Thread(() -> {
          try {
            while (procOut.readLine() != null) {}
          } catch (IOException ignored) {}
        }, "bench-drain-" + label);
        drain.setDaemon(true);
        drain.start();
        return line;
      }
    }
    proc.destroyForcibly();
    throw new IllegalStateException(label + " failed to start before READY");
  }

  private static Map<String, String> parseKv(String line) {
    Map<String, String> map = new LinkedHashMap<>();
    int start = line.startsWith("OK ") ? 3 : 0;
    for (String token : line.substring(start).split(" ")) {
      int eq = token.indexOf('=');
      if (eq > 0) {
        map.put(token.substring(0, eq), token.substring(eq + 1));
      }
    }
    return map;
  }

  // ==================== Worker JVM Role ====================

  private static void runWorkerRole(Config cfg) throws Exception {
    TransportProperties props = new TransportProperties();
    props.setBatchLinger(Duration.ofMillis(cfg.batchLingerMs));
    TransportTuning tuning = TransportTuning.of(props);
    GrpcWorkerServer server = new GrpcWorkerServer(
      GrpcWorkerServer.Config.singleTenant(cfg.workerPort, tuning, APP_NAME)
    );
    WireFrame greeting = WireCodec.encodeHeartbeat(
      new io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage(1L, WORKER_NODE_ID, 1L)
    );
    server.onSessionOpened(tenant -> greeting, null);
    server.start();

    MetricsTracker metrics = new MetricsTracker();
    AtomicLong emitCount = new AtomicLong();
    AtomicLong emitAccepted = new AtomicLong();
    LogLinearHistogram emitHist = new LogLinearHistogram();
    AtomicReference<Recording> activeJfr = new AtomicReference<>();
    ExecutorService emitPool = Executors.newFixedThreadPool(8, new ZetaThreadFactory("bench-emit"));

    try (ServerSocket ctrl = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      System.out.println("READY " + server.port() + " " + ctrl.getLocalPort());
      System.out.flush();
      try (
        Socket sock = ctrl.accept();
        BufferedReader in = new BufferedReader(new InputStreamReader(sock.getInputStream(), StandardCharsets.UTF_8));
        PrintWriter out = new PrintWriter(
          new BufferedWriter(new OutputStreamWriter(sock.getOutputStream(), StandardCharsets.UTF_8)),
          true
        )
      ) {
        String line;
        long droppedStart = 0L;
        while ((line = in.readLine()) != null) {
          String[] parts = line.split(" ");
          String cmd = parts[0];
          try {
            switch (cmd) {
              case "RESET" -> {
                emitCount.set(0L);
                emitAccepted.set(0L);
                emitHist.reset();
                droppedStart = server.sessions().dropped();
                metrics.reset();
                out.println("OK");
              }
              case "BURST" -> {
                String kind = parts[1];
                int rate = Integer.parseInt(parts[2]);
                int durationMs = Integer.parseInt(parts[3]);
                int prefixes = Integer.parseInt(parts[4]);
                int emitters = Integer.parseInt(parts[5]);
                int excludeSpread = Integer.parseInt(parts[6]);
                String dist = parts[7];
                runBurst(
                  server,
                  emitPool,
                  kind,
                  rate,
                  durationMs,
                  prefixes,
                  emitters,
                  excludeSpread,
                  dist,
                  emitCount,
                  emitAccepted,
                  "prefix".equals(cfg.subscriptions),
                  emitHist
                );
                out.println("OK");
              }
              case "SNAP" -> {
                StringBuilder sb = new StringBuilder("OK ");
                long curDropped = server.sessions().dropped();
                sb.append("live=").append(server.sessions().size());
                sb.append(" droppedTotal=").append(curDropped);
                sb.append(" droppedStart=").append(droppedStart);
                sb.append(" droppedDelta=").append(curDropped - droppedStart);
                sb.append(" opened=").append(server.sessions().opened());
                sb.append(" emitCount=").append(emitCount.get());
                sb.append(" emitAccepted=").append(emitAccepted.get());
                sb.append(" emitP50Us=").append(formatUs(emitHist.percentileNanos(0.50)));
                sb.append(" emitP95Us=").append(formatUs(emitHist.percentileNanos(0.95)));
                sb.append(" emitP99Us=").append(formatUs(emitHist.percentileNanos(0.99)));
                sb.append(" emitMaxUs=").append(formatUs(emitHist.maxNanos()));
                sb.append(' ').append(metrics.snapshot());
                out.println(sb);
              }
              case "JFR_START" -> {
                Recording rec = new Recording(Configuration.getConfiguration("profile"));
                rec.setDestination(Path.of(parts[1]));
                rec.start();
                activeJfr.set(rec);
                out.println("OK");
              }
              case "JFR_STOP" -> {
                Recording rec = activeJfr.getAndSet(null);
                if (rec != null) {
                  rec.stop();
                  rec.close();
                }
                out.println("OK");
              }
              case "QUIT" -> {
                out.println("OK");
                return;
              }
              default -> out.println("ERR unknown=" + cmd);
            }
          } catch (Throwable t) {
            out.println("ERR " + t.getClass().getSimpleName() + ":" + t.getMessage());
          }
        }
      }
    } finally {
      Recording rec = activeJfr.getAndSet(null);
      if (rec != null) {
        rec.close();
      }
      emitPool.shutdownNow();
      server.close();
    }
  }

  private static void runBurst(
    GrpcWorkerServer server,
    ExecutorService emitPool,
    String kind,
    int ratePerSec,
    int durationMs,
    int prefixes,
    int emitters,
    int excludeSpread,
    String dist,
    AtomicLong emitCount,
    AtomicLong emitAccepted,
    boolean sendByKey,
    LogLinearHistogram emitHist
  ) throws InterruptedException {
    String[][] keys = buildKeyTable(prefixes);
    String[] origins = buildOriginTable(excludeSpread);
    boolean isSync = "sync".equals(kind);
    boolean skewed = "hotprefix50".equals(dist);
    long durationNs = TimeUnit.MILLISECONDS.toNanos(durationMs);
    long startNs = System.nanoTime();
    long endNs = startNs + durationNs;
    int perThreadRate = Math.max(1, ratePerSec / emitters);
    int remainder = ratePerSec - perThreadRate * emitters;
    CountDownLatch done = new CountDownLatch(emitters);

    for (int t = 0; t < emitters; t++) {
      final int threadIdx = t;
      final int myRate = perThreadRate + (t < remainder ? 1 : 0);
      emitPool.execute(() -> {
        LogLinearHistogram localHist = new LogLinearHistogram();
        long localEmitted = 0L;
        long localAccepted = 0L;
        long intervalNs = 1_000_000_000L / myRate;
        long nextNs = startNs + (threadIdx * intervalNs) / emitters;
        long seq = 1L + threadIdx * 10_000_000L;
        int rng = 0x9E3779B9 ^ (threadIdx + 1);
        try {
          while (true) {
            long now = System.nanoTime();
            if (now >= endNs) {
              break;
            }
            if (nextNs > now) {
              long waitNs = nextNs - now;
              if (waitNs > 200_000L) {
                LockSupport.parkNanos(waitNs - 100_000L);
              } else {
                Thread.onSpinWait();
              }
              continue;
            }
            rng ^= rng << 13;
            rng ^= rng >>> 17;
            rng ^= rng << 5;
            int positive = rng & 0x7FFFFFFF;
            int prefixIdx;
            if (skewed && prefixes > 1) {
              prefixIdx = (positive & 1) == 0 ? 0 : 1 + ((positive >>> 1) % (prefixes - 1));
            } else {
              prefixIdx = positive % prefixes;
            }
            String key = keys[prefixIdx][(positive >>> 8) % KEYS_PER_PREFIX];
            long version = seq++;
            long t0 = System.nanoTime();
            int accepted;
            if (isSync) {
              String origin = origins.length == 0 ? null : origins[(int) (version % origins.length)];
              String sender = origin == null ? "bench-origin" : origin;
              WireFrame frame = WireCodec.encodeSync(sender, version, SyncType.INVALIDATE, t0, version, key);
              if (sendByKey) {
                accepted = server.sessions(APP_NAME).sendKey(key, frame, origin);
              } else {
                accepted = origin == null ? server.broadcast(frame) : server.broadcast(APP_NAME, frame, origin);
              }
            } else {
              DecisionKind dk = (version & 1L) == 0L ? DecisionKind.HOT : DecisionKind.COOL;
              WireFrame frame = WireCodec.encodeDecision(key, dk, version, 1L, t0, WORKER_NODE_ID);
              accepted = sendByKey ? server.sessions(APP_NAME).sendKey(key, frame) : server.broadcast(frame);
            }
            long elapsed = System.nanoTime() - t0;
            localHist.record(elapsed);
            localEmitted++;
            localAccepted += accepted;
            nextNs += intervalNs;
          }
        } finally {
          emitCount.addAndGet(localEmitted);
          emitAccepted.addAndGet(localAccepted);
          emitHist.mergeFrom(localHist);
          done.countDown();
        }
      });
    }
    done.await();
  }

  private static String[][] buildKeyTable(int prefixes) {
    String[][] table = new String[prefixes][KEYS_PER_PREFIX];
    for (int p = 0; p < prefixes; p++) {
      for (int k = 0; k < KEYS_PER_PREFIX; k++) {
        table[p][k] = "svc" + p + ":item:" + k;
      }
    }
    return table;
  }

  private static String[] buildOriginTable(int excludeSpread) {
    if (excludeSpread <= 0) {
      return new String[0];
    }
    String[] origins = new String[excludeSpread];
    for (int i = 0; i < excludeSpread; i++) {
      origins[i] = INSTANCE_PREFIX + i;
    }
    return origins;
  }

  // ==================== Client JVM Role ====================

  private static void runClientsRole(Config cfg) throws Exception {
    TransportProperties props = new TransportProperties();
    TransportTuning tuning = TransportTuning.of(props);
    List<ManagedChannel> channels = new ArrayList<>();
    List<ClientCall<?, ?>> calls = new ArrayList<>();
    CopyOnWriteArrayList<ClientStats> threadStatsList = new CopyOnWriteArrayList<>();
    ThreadLocal<ClientStats> threadStats = ThreadLocal.withInitial(() -> {
      ClientStats stats = new ClientStats();
      threadStatsList.add(stats);
      return stats;
    });
    AtomicBoolean measuring = new AtomicBoolean(false);
    AtomicInteger prefixCount = new AtomicInteger(cfg.prefixes);
    AtomicReference<byte[][]> prefixBytesRef = new AtomicReference<>(buildPrefixBytes(cfg.prefixes));
    WireFrame subscribeFrame = WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false);
    AtomicInteger greeted = new AtomicInteger();
    AtomicInteger connectedCount = new AtomicInteger();
    MetricsTracker metrics = new MetricsTracker();

    try (ServerSocket ctrl = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      System.out.println("READY " + ctrl.getLocalPort());
      System.out.flush();
      try (
        Socket sock = ctrl.accept();
        BufferedReader in = new BufferedReader(new InputStreamReader(sock.getInputStream(), StandardCharsets.UTF_8));
        PrintWriter out = new PrintWriter(
          new BufferedWriter(new OutputStreamWriter(sock.getOutputStream(), StandardCharsets.UTF_8)),
          true
        )
      ) {
        String line;
        while ((line = in.readLine()) != null) {
          String[] parts = line.split(" ");
          String cmd = parts[0];
          try {
            switch (cmd) {
              case "CONNECT" -> {
                int target = Integer.parseInt(parts[1]);
                int p = Integer.parseInt(parts[2]);
                int slowCount = Integer.parseInt(parts[3]);
                prefixCount.set(p);
                prefixBytesRef.set(buildPrefixBytes(p));
                long t0 = System.nanoTime();
                while (connectedCount.get() < target) {
                  int batchEnd = Math.min(target, connectedCount.get() + CONNECT_BATCH_SIZE);
                  for (int i = connectedCount.get(); i < batchEnd; i++) {
                    final int idx = i;
                    final boolean isSlow = idx < slowCount;
                    final WireFrame callSubscribe = "prefix".equals(cfg.subscriptions)
                      ? WireCodec.encodeSubscribe(PrefixSubscription.of("svc" + (idx % cfg.prefixes) + ":"), false)
                      : subscribeFrame;
                    ManagedChannel channel = NettyChannelBuilder.forAddress(cfg.workerHost, cfg.workerPort)
                      .usePlaintext()
                      .executor(DIRECT_EXECUTOR)
                      .maxInboundMessageSize(tuning.maxInboundMessageBytes())
                      .keepAliveTime(tuning.keepAliveMillis(), TimeUnit.MILLISECONDS)
                      .keepAliveTimeout(tuning.keepAliveTimeoutMillis(), TimeUnit.MILLISECONDS)
                      .keepAliveWithoutCalls(tuning.keepAliveWithoutCalls())
                      .flowControlWindow(tuning.flowControlWindowBytes())
                      .intercept(
                        MetadataUtils.newAttachHeadersInterceptor(
                          TransportMethods.handshakeHeaders(
                            APP_NAME,
                            ZetaAppProperties.DEFAULT_GROUP,
                            INSTANCE_PREFIX + idx
                          )
                        )
                      )
                      .build();
                    ClientCall<WireFrame, WireFrame> call = channel.newCall(
                      TransportMethods.DOWNLINK,
                      CallOptions.DEFAULT
                    );
                    call.start(
                      new ClientCall.Listener<>() {
                        private boolean gotGreeting;
                        private int consumed;

                        @Override
                        public void onMessage(WireFrame frame) {
                          ClientStats st = threadStats.get();
                          boolean measure = measuring.get();
                          byte tag = frame.tag();
                          if (tag == WireFrame.TAG_HEARTBEAT) {
                            if (!gotGreeting) {
                              gotGreeting = true;
                              greeted.incrementAndGet();
                            }
                            if (measure) {
                              st.heartbeats++;
                            }
                          } else {
                            if (measure) {
                              st.outerFrames++;
                              st.wireBytes += frame.size();
                            }
                            byte[][] prefixes = prefixBytesRef.get();
                            byte[] myPrefix = prefixes[idx % prefixes.length];
                            if (tag == WireFrame.TAG_BATCH) {
                              recordBatch(frame.bytes(), myPrefix, st, measure, System.nanoTime());
                            } else {
                              if (measure) {
                                st.b1++;
                              }
                              recordInner(
                                frame.bytes(),
                                0,
                                frame.bytes().length,
                                myPrefix,
                                st,
                                measure,
                                System.nanoTime()
                              );
                            }
                          }
                          if (!isSlow && ++consumed >= CLIENT_REFILL) {
                            consumed = 0;
                            call.request(CLIENT_REFILL);
                          }
                        }

                        @Override
                        public void onClose(Status status, Metadata trailers) {}
                      },
                      new Metadata()
                    );
                    call.sendMessage(callSubscribe);
                    call.halfClose();
                    call.request(isSlow ? 1 : CLIENT_PREFETCH);
                    channels.add(channel);
                    calls.add(call);
                    connectedCount.incrementAndGet();
                  }
                  long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                  while (greeted.get() < batchEnd && System.nanoTime() < deadline) {
                    Thread.sleep(5);
                  }
                  if (greeted.get() < batchEnd) {
                    throw new IllegalStateException(
                      "Timed out waiting for greetings: got " + greeted.get() + " of " + batchEnd
                    );
                  }
                }
                long connectMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                out.println("OK connected=" + greeted.get() + " connectMs=" + connectMs);
              }
              case "RESET" -> {
                int p = Integer.parseInt(parts[1]);
                boolean enableMeasure = Boolean.parseBoolean(parts[2]);
                prefixCount.set(p);
                prefixBytesRef.set(buildPrefixBytes(p));
                measuring.set(false);
                for (ClientStats st : threadStatsList) {
                  st.reset();
                }
                metrics.reset();
                measuring.set(enableMeasure);
                out.println("OK");
              }
              case "SNAP" -> {
                long heartbeats = 0L;
                long outerFrames = 0L;
                long innerFrames = 0L;
                long wireBytes = 0L;
                long matched = 0L;
                long wasted = 0L;
                long batches = 0L;
                long batchItems = 0L;
                long maxBatch = 0L;
                long b1 = 0L;
                long b2_4 = 0L;
                long b5_16 = 0L;
                long b17_32 = 0L;
                LogLinearHistogram lat = new LogLinearHistogram();
                for (ClientStats st : threadStatsList) {
                  heartbeats += st.heartbeats;
                  outerFrames += st.outerFrames;
                  innerFrames += st.innerFrames;
                  wireBytes += st.wireBytes;
                  matched += st.matched;
                  wasted += st.wasted;
                  batches += st.batches;
                  batchItems += st.batchItems;
                  if (st.maxBatch > maxBatch) {
                    maxBatch = st.maxBatch;
                  }
                  b1 += st.b1;
                  b2_4 += st.b2_4;
                  b5_16 += st.b5_16;
                  b17_32 += st.b17_32;
                  lat.mergeFrom(st.lat);
                }
                double avgBatch = outerFrames == 0L ? 0.0 : innerFrames / (double) outerFrames;
                Map<String, String> m = parseKv("OK " + metrics.snapshot());
                StringBuilder sb = new StringBuilder("OK ");
                sb.append("connected=").append(greeted.get());
                sb.append(" heartbeats=").append(heartbeats);
                sb.append(" outerFrames=").append(outerFrames);
                sb.append(" innerFrames=").append(innerFrames);
                sb.append(" wireBytes=").append(wireBytes);
                sb.append(" matched=").append(matched);
                sb.append(" wasted=").append(wasted);
                sb.append(" batches=").append(batches);
                sb.append(" batchItems=").append(batchItems);
                sb.append(" avgBatch=").append(String.format(Locale.ROOT, "%.2f", avgBatch));
                sb.append(" maxBatch=").append(maxBatch);
                sb.append(" b1=").append(b1);
                sb.append(" b2_4=").append(b2_4);
                sb.append(" b5_16=").append(b5_16);
                sb.append(" b17_32=").append(b17_32);
                sb.append(" latP50Us=").append(formatUs(lat.percentileNanos(0.50)));
                sb.append(" latP95Us=").append(formatUs(lat.percentileNanos(0.95)));
                sb.append(" latP99Us=").append(formatUs(lat.percentileNanos(0.99)));
                sb.append(" latMaxUs=").append(formatUs(lat.maxNanos()));
                sb.append(" clientCpuCores=").append(m.get("cpuCores"));
                sb.append(" clientHeapMiB=").append(m.get("heapUsedMiB"));
                sb.append(" clientDirectMiB=").append(m.get("directUsedMiB"));
                sb.append(" clientThreads=").append(m.get("threads"));
                out.println(sb);
              }
              case "QUIT" -> {
                out.println("OK");
                return;
              }
              default -> out.println("ERR unknown=" + cmd);
            }
          } catch (Throwable t) {
            out.println("ERR " + t.getClass().getSimpleName() + ":" + t.getMessage());
          }
        }
      }
    } finally {
      for (ClientCall<?, ?> call : calls) {
        try {
          call.cancel("shutdown", null);
        } catch (Exception ignored) {}
      }
      for (ManagedChannel ch : channels) {
        ch.shutdownNow();
      }
    }
  }

  private static byte[][] buildPrefixBytes(int prefixes) {
    byte[][] out = new byte[prefixes][];
    for (int i = 0; i < prefixes; i++) {
      out[i] = ("svc" + i + ":").getBytes(StandardCharsets.UTF_8);
    }
    return out;
  }

  private static void recordBatch(byte[] bytes, byte[] myPrefix, ClientStats st, boolean measure, long nowNs) {
    int pos = 1;
    long countState = readVarInt(bytes, pos);
    pos = (int) (countState >>> 32);
    int count = (int) countState;
    if (measure) {
      st.batches++;
      st.batchItems += count;
      if (count > st.maxBatch) {
        st.maxBatch = count;
      }
      if (count == 1) {
        st.b1++;
      } else if (count <= 4) {
        st.b2_4++;
      } else if (count <= 16) {
        st.b5_16++;
      } else {
        st.b17_32++;
      }
    }
    for (int i = 0; i < count; i++) {
      long lenState = readVarInt(bytes, pos);
      pos = (int) (lenState >>> 32);
      int len = (int) lenState;
      recordInner(bytes, pos, len, myPrefix, st, measure, nowNs);
      pos += len;
    }
  }

  private static void recordInner(
    byte[] bytes,
    int offset,
    int len,
    byte[] myPrefix,
    ClientStats st,
    boolean measure,
    long nowNs
  ) {
    byte tag = bytes[offset];
    if (tag == WireFrame.TAG_HEARTBEAT) {
      if (measure) {
        st.heartbeats++;
      }
      return;
    }
    if (!measure) {
      return;
    }
    int pos = offset + 1;
    long sendNs = 0L;
    int keyStart = -1;
    int keyLen = 0;
    if (tag == WireFrame.TAG_DECISION) {
      pos += 1 + Long.BYTES * 2; // kind + version + epoch
      sendNs = readLongBigEndian(bytes, pos);
      pos += Long.BYTES;
      pos = skipNullableString(bytes, pos); // nodeId
      long kState = readVarInt(bytes, pos);
      keyStart = (int) (kState >>> 32);
      keyLen = (int) kState;
    } else if (tag == WireFrame.TAG_SYNC) {
      pos = skipNullableString(bytes, pos); // originInstance
      pos = skipVarInt(bytes, pos); // originNodeId
      pos += 1; // type
      sendNs = readLongBigEndian(bytes, pos);
      pos += Long.BYTES * 2; // id + version
      long kState = readVarInt(bytes, pos);
      keyStart = (int) (kState >>> 32);
      keyLen = (int) kState;
    } else {
      return;
    }
    st.innerFrames++;
    if (sendNs > 0L) {
      long lat = nowNs - sendNs;
      if (lat >= 0L) {
        st.lat.record(lat);
      }
    }
    if (keyStart >= 0 && keyLen >= myPrefix.length && startsWith(bytes, keyStart, myPrefix)) {
      st.matched++;
    } else {
      st.wasted++;
    }
  }

  private static boolean startsWith(byte[] buf, int offset, byte[] prefix) {
    for (int i = 0; i < prefix.length; i++) {
      if (buf[offset + i] != prefix[i]) {
        return false;
      }
    }
    return true;
  }

  private static int skipNullableString(byte[] bytes, int pos) {
    long state = readVarInt(bytes, pos);
    int next = (int) (state >>> 32);
    int encoded = (int) state;
    return encoded == 0 ? next : next + (encoded - 1);
  }

  private static int skipVarInt(byte[] bytes, int pos) {
    while ((bytes[pos++] & 0x80) != 0) {}
    return pos;
  }

  private static long readVarInt(byte[] bytes, int pos) {
    byte first = bytes[pos++];
    if (first >= 0) {
      return ((long) pos << 32) | first;
    }
    int result = first & 0x7F;
    for (int shift = 7; shift < Integer.SIZE; shift += 7) {
      byte next = bytes[pos++];
      result |= (next & 0x7F) << shift;
      if ((next & 0x80) == 0) {
        return ((long) pos << 32) | (result & 0xFFFFFFFFL);
      }
    }
    throw new IllegalArgumentException("Malformed varint");
  }

  private static long readLongBigEndian(byte[] b, int pos) {
    return (
      ((long) (b[pos] & 0xFF) << 56) |
      ((long) (b[pos + 1] & 0xFF) << 48) |
      ((long) (b[pos + 2] & 0xFF) << 40) |
      ((long) (b[pos + 3] & 0xFF) << 32) |
      ((long) (b[pos + 4] & 0xFF) << 24) |
      ((long) (b[pos + 5] & 0xFF) << 16) |
      ((long) (b[pos + 6] & 0xFF) << 8) |
      (b[pos + 7] & 0xFF)
    );
  }

  private static final class ClientStats {

    long heartbeats;
    long outerFrames;
    long innerFrames;
    long wireBytes;
    long matched;
    long wasted;
    long batches;
    long batchItems;
    long maxBatch;
    long b1;
    long b2_4;
    long b5_16;
    long b17_32;
    final LogLinearHistogram lat = new LogLinearHistogram();

    void reset() {
      heartbeats = 0L;
      outerFrames = 0L;
      innerFrames = 0L;
      wireBytes = 0L;
      matched = 0L;
      wasted = 0L;
      batches = 0L;
      batchItems = 0L;
      maxBatch = 0L;
      b1 = 0L;
      b2_4 = 0L;
      b5_16 = 0L;
      b17_32 = 0L;
      lat.reset();
    }
  }

  // ==================== Shared Telemetry Helpers ====================

  private static final class MetricsTracker {

    private final OperatingSystemMXBean os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    private final MemoryMXBean memory = ManagementFactory.getMemoryMXBean();
    private final List<GarbageCollectorMXBean> gcs = ManagementFactory.getGarbageCollectorMXBeans();
    private final BufferPoolMXBean directPool;
    private final int cores = Runtime.getRuntime().availableProcessors();

    private long startWallNs;
    private long startCpuNs;
    private long startGcCount;
    private long startGcMs;
    private Map<Long, Long> startThreadCpu = Map.of();
    private Map<Long, Long> startThreadAlloc = Map.of();

    MetricsTracker() {
      threads.setThreadCpuTimeEnabled(true);
      threads.setThreadAllocatedMemoryEnabled(true);
      BufferPoolMXBean found = null;
      for (BufferPoolMXBean pool : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)) {
        if ("direct".equals(pool.getName())) {
          found = pool;
          break;
        }
      }
      this.directPool = found;
      reset();
    }

    void reset() {
      startWallNs = System.nanoTime();
      startCpuNs = os.getProcessCpuTime();
      startGcCount = totalGcCount();
      startGcMs = totalGcMs();
      long[] ids = threads.getAllThreadIds();
      Map<Long, Long> cpuMap = new HashMap<>(ids.length * 2);
      Map<Long, Long> allocMap = new HashMap<>(ids.length * 2);
      for (long id : ids) {
        long c = threads.getThreadCpuTime(id);
        if (c >= 0L) {
          cpuMap.put(id, c);
        }
        long a = threads.getThreadAllocatedBytes(id);
        if (a >= 0L) {
          allocMap.put(id, a);
        }
      }
      startThreadCpu = cpuMap;
      startThreadAlloc = allocMap;
    }

    String snapshot() {
      long wallNs = Math.max(1L, System.nanoTime() - startWallNs);
      long procCpuNs = Math.max(0L, os.getProcessCpuTime() - startCpuNs);
      double cpuCores = procCpuNs / (double) wallNs;
      double cpuPct = (100.0 * cpuCores) / cores;
      long gcCount = totalGcCount() - startGcCount;
      long gcMs = totalGcMs() - startGcMs;

      long fanoutNs = 0L;
      long drainNs = 0L;
      long nettyNs = 0L;
      long emitNs = 0L;
      long otherNs = 0L;
      long allocBytes = 0L;

      for (long id : threads.getAllThreadIds()) {
        long curCpu = threads.getThreadCpuTime(id);
        if (curCpu >= 0L) {
          long delta = curCpu - startThreadCpu.getOrDefault(id, 0L);
          if (delta > 0L) {
            var info = threads.getThreadInfo(id, 0);
            String name = info == null ? "" : info.getThreadName();
            if (name.startsWith("zeta-grpc-fanout")) {
              fanoutNs += delta;
            } else if (name.startsWith("zeta-grpc-drain")) {
              drainNs += delta;
            } else if (
              name.contains("ELG") ||
              name.contains("nioEventLoop") ||
              name.contains("grpc-nio") ||
              name.contains("grpc-default-worker")
            ) {
              nettyNs += delta;
            } else if (name.startsWith("bench-emit")) {
              emitNs += delta;
            } else {
              otherNs += delta;
            }
          }
        }
        long curAlloc = threads.getThreadAllocatedBytes(id);
        if (curAlloc >= 0L) {
          long aDelta = curAlloc - startThreadAlloc.getOrDefault(id, 0L);
          if (aDelta > 0L) {
            allocBytes += aDelta;
          }
        }
      }

      MemoryUsage heap = memory.getHeapMemoryUsage();
      double heapUsedMiB = heap.getUsed() / (1024.0 * 1024.0);
      double heapCommMiB = heap.getCommitted() / (1024.0 * 1024.0);
      double directUsedMiB = directPool == null ? 0.0 : directPool.getMemoryUsed() / (1024.0 * 1024.0);
      double directCapMiB = directPool == null ? 0.0 : directPool.getTotalCapacity() / (1024.0 * 1024.0);
      long directCount = directPool == null ? 0L : directPool.getCount();
      double allocMiBps = allocBytes / (1024.0 * 1024.0) / (wallNs / 1_000_000_000.0);

      return String.format(
        Locale.ROOT,
        "cpuCores=%.2f cpuPct=%.1f tgFanout=%.2f tgDrain=%.2f tgNetty=%.2f tgEmit=%.2f tgOther=%.2f allocMiBps=%.1f heapUsedMiB=%.1f heapCommMiB=%.1f directUsedMiB=%.1f directCapMiB=%.1f directCount=%d threads=%d peakThreads=%d gcCount=%d gcMs=%d",
        cpuCores,
        cpuPct,
        fanoutNs / (double) wallNs,
        drainNs / (double) wallNs,
        nettyNs / (double) wallNs,
        emitNs / (double) wallNs,
        otherNs / (double) wallNs,
        allocMiBps,
        heapUsedMiB,
        heapCommMiB,
        directUsedMiB,
        directCapMiB,
        directCount,
        threads.getThreadCount(),
        threads.getPeakThreadCount(),
        gcCount,
        gcMs
      );
    }

    private long totalGcCount() {
      long total = 0L;
      for (GarbageCollectorMXBean gc : gcs) {
        long c = gc.getCollectionCount();
        if (c > 0L) {
          total += c;
        }
      }
      return total;
    }

    private long totalGcMs() {
      long total = 0L;
      for (GarbageCollectorMXBean gc : gcs) {
        long t = gc.getCollectionTime();
        if (t > 0L) {
          total += t;
        }
      }
      return total;
    }
  }

  /**
   * Compact zero-allocation histogram covering 0 ns .. ~68 s with 4 sub-buckets per power of two
   * (max relative error ~25% at worst, tight enough to spot knees and tail shifts cleanly).
   */
  private static final class LogLinearHistogram {

    private static final int SUB_BITS = 2;
    private static final int SUB_BUCKETS = 1 << SUB_BITS;
    private static final int MAX_BUCKETS = 38 * SUB_BUCKETS;

    private final long[] counts = new long[MAX_BUCKETS];
    private long total;
    private long max;

    void reset() {
      Arrays.fill(counts, 0L);
      total = 0L;
      max = 0L;
    }

    void record(long valueNs) {
      if (valueNs < 0L) {
        valueNs = 0L;
      }
      counts[bucket(valueNs)]++;
      total++;
      if (valueNs > max) {
        max = valueNs;
      }
    }

    void mergeFrom(LogLinearHistogram other) {
      for (int i = 0; i < MAX_BUCKETS; i++) {
        counts[i] += other.counts[i];
      }
      total += other.total;
      if (other.max > max) {
        max = other.max;
      }
    }

    long maxNanos() {
      return max;
    }

    long percentileNanos(double p) {
      if (total == 0L) {
        return 0L;
      }
      long target = Math.max(1L, (long) Math.ceil(p * total));
      long acc = 0L;
      for (int i = 0; i < MAX_BUCKETS; i++) {
        acc += counts[i];
        if (acc >= target) {
          return bucketMidpoint(i);
        }
      }
      return max;
    }

    private static int bucket(long v) {
      if (v < SUB_BUCKETS) {
        return (int) v;
      }
      int msb = 63 - Long.numberOfLeadingZeros(v);
      int idx = ((msb - SUB_BITS + 1) << SUB_BITS) | (int) ((v >>> (msb - SUB_BITS)) & (SUB_BUCKETS - 1));
      return Math.min(MAX_BUCKETS - 1, idx);
    }

    private static long bucketMidpoint(int idx) {
      if (idx < SUB_BUCKETS) {
        return idx;
      }
      int exp = (idx >>> SUB_BITS) + SUB_BITS - 1;
      int sub = idx & (SUB_BUCKETS - 1);
      long base = (1L << exp) + ((long) sub << (exp - SUB_BITS));
      long step = 1L << Math.max(0, exp - SUB_BITS);
      return base + (step >>> 1);
    }
  }

  private static String formatUs(long nanos) {
    return String.format(Locale.ROOT, "%.0f", nanos / 1000.0);
  }
}
