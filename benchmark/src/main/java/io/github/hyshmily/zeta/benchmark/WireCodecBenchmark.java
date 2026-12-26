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

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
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
import org.openjdk.jmh.annotations.Warmup;

/**
 * Cost of encoding and decoding each {@link WireCodec} frame kind: report batch, decision,
 * single-key sync, sync invalidation batch, and heartbeat.
 *
 * <pre>
 *   java -jar benchmark/target/benchmarks.jar WireCodecBenchmark
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Benchmark)
public class WireCodecBenchmark {

  private static final int BATCH_SIZE = 32;
  private static final long MSG_ID = 1_700_000_000_000L;
  private static final long ORIGIN_NODE_ID = 42L;
  private static final long VERSION = 12_345L;
  private static final long EPOCH = 7L;
  private static final String APP_NAME = "bench-app";
  private static final String WORKER_ID = "worker-01";
  private static final String CACHE_KEY = "bench:user:42";
  private static final String SELF_INSTANCE = "app-self";
  private static final String ORIGIN_INSTANCE = "app-origin";
  private static final Predicate<String> ACCEPT_APP = app -> true;
  private static final WireCodec.ReportGate ACCEPT_REPORT = (app, ts, epoch, size) -> true;

  private WorkerHeartbeatMessage heartbeat;
  private List<SyncEntry> syncEntries;
  private WireFrame heartbeatFrame;
  private WireFrame syncBatchFrame;
  private WireFrame decisionFrame;
  private WireFrame reportFrame;
  private ReportMessage report;
  private WireFrame syncFrame;
  private SyncEvent syncEvent;

  @Setup(Level.Trial)
  public void setup() {
    String[] keys = new String[BATCH_SIZE];
    long[] counts = new long[BATCH_SIZE];
    List<SyncEntry> entries = new ArrayList<>(BATCH_SIZE);
    for (int i = 0; i < BATCH_SIZE; i++) {
      keys[i] = "bench:item:" + i;
      counts[i] = 10L + i;
      entries.add(new SyncEntry(keys[i], VERSION + i));
    }

    report = new ReportMessage(MSG_ID, APP_NAME, MSG_ID, EPOCH, keys, counts, BATCH_SIZE);
    syncEvent = new SyncEvent(CACHE_KEY, SyncType.INVALIDATE, VERSION, MSG_ID);
    syncEntries = List.copyOf(entries);
    heartbeat = new WorkerHeartbeatMessage(MSG_ID, WORKER_ID, EPOCH, APP_NAME);

    reportFrame = WireCodec.encodeReport(report);
    decisionFrame = WireCodec.encodeDecision(CACHE_KEY, DecisionKind.HOT, VERSION, EPOCH, MSG_ID, WORKER_ID, APP_NAME);
    syncFrame = WireCodec.encodeSync(
      APP_NAME,
      ORIGIN_INSTANCE,
      ORIGIN_NODE_ID,
      syncEvent.type(),
      syncEvent.traceId(),
      syncEvent.version(),
      syncEvent.key()
    );
    syncBatchFrame = WireCodec.encodeSyncBatch(APP_NAME, ORIGIN_INSTANCE, ORIGIN_NODE_ID, MSG_ID, syncEntries);
    heartbeatFrame = WireCodec.encodeHeartbeat(heartbeat);
  }

  @Benchmark
  public WireFrame encodeReport() {
    return WireCodec.encodeReport(report);
  }

  @Benchmark
  public ReportMessage decodeReport() {
    return WireCodec.decodeReport(reportFrame, ACCEPT_REPORT);
  }

  @Benchmark
  public WireFrame encodeDecision() {
    return WireCodec.encodeDecision(CACHE_KEY, DecisionKind.HOT, VERSION, EPOCH, MSG_ID, WORKER_ID, APP_NAME);
  }

  @Benchmark
  public WorkerDecision decodeDecision() {
    return WireCodec.decodeDecision(decisionFrame, ACCEPT_APP);
  }

  @Benchmark
  public WireFrame encodeSync() {
    return WireCodec.encodeSync(
      APP_NAME,
      ORIGIN_INSTANCE,
      ORIGIN_NODE_ID,
      syncEvent.type(),
      syncEvent.traceId(),
      syncEvent.version(),
      syncEvent.key()
    );
  }

  @Benchmark
  public WireCodec.DecodedSync decodeSync() {
    return WireCodec.decodeSync(syncFrame, ACCEPT_APP, SELF_INSTANCE);
  }

  @Benchmark
  public WireFrame encodeSyncBatch() {
    return WireCodec.encodeSyncBatch(APP_NAME, ORIGIN_INSTANCE, ORIGIN_NODE_ID, MSG_ID, syncEntries);
  }

  @Benchmark
  public WireCodec.DecodedSync decodeSyncBatch() {
    return WireCodec.decodeSync(syncBatchFrame, ACCEPT_APP, SELF_INSTANCE);
  }

  @Benchmark
  public WireFrame encodeHeartbeat() {
    return WireCodec.encodeHeartbeat(heartbeat);
  }

  @Benchmark
  public WorkerHeartbeatMessage decodeHeartbeat() {
    return WireCodec.decodeHeartbeat(heartbeatFrame);
  }
}
