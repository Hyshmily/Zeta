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
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Fan-out cost of {@link SessionRegistry#broadcast} comparing direct inline mode against sharded
 * asynchronous fan-out across ready downlink sessions.
 *
 * <pre>
 *   java -jar benchmark/target/benchmarks.jar SessionBroadcastBenchmark
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Benchmark)
public class SessionBroadcastBenchmark {

  private static final int QUEUE_CAPACITY = 4_096;
  private static final int BYTE_CAPACITY = 4 * 1024 * 1024;
  private static final int MAX_BATCH_BYTES = 64 * 1024;
  private static final int FANOUT_SHARDS = 8;
  private static final String EXCLUDED_INSTANCE = "bench-app-0";
  private static final long SHUTDOWN_SECONDS = 5L;

  @Param({ "1", "16", "64", "512", "2048" })
  int sessions;

  @Param({ "direct", "sharded" })
  String mode;

  private SessionRegistry registry;
  private ExecutorService drainExecutor;
  private ExecutorService fanoutExecutor;
  private WireFrame decisionFrame;
  private WireFrame syncFrame;

  @Setup(Level.Trial)
  public void setup() {
    drainExecutor = Executors.newSingleThreadExecutor(new ZetaThreadFactory("bench-session-drain"));
    if ("sharded".equals(mode)) {
      fanoutExecutor = Executors.newFixedThreadPool(FANOUT_SHARDS, new ZetaThreadFactory("bench-fanout"));
      registry = new SessionRegistry(FANOUT_SHARDS, MAX_BATCH_BYTES, fanoutExecutor);
    } else {
      fanoutExecutor = null;
      registry = new SessionRegistry();
    }
    decisionFrame = WireCodec.encodeDecision(
      "bench:hot:42",
      DecisionKind.HOT,
      100L,
      1L,
      1_700_000_000_000L,
      "worker-01",
      "bench-app"
    );
    syncFrame = WireCodec.encodeSync(
      "bench-app",
      EXCLUDED_INSTANCE,
      1L,
      SyncType.INVALIDATE,
      1_700_000_000_000L,
      100L,
      "bench:item:42"
    );
    for (int i = 0; i < sessions; i++) {
      registry.open("bench-app-" + i, new NoOpObserver(), null, QUEUE_CAPACITY, BYTE_CAPACITY, drainExecutor);
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() {
    registry.closeAll();
    if (fanoutExecutor != null) {
      fanoutExecutor.shutdownNow();
    }
    drainExecutor.shutdownNow();
    try {
      boolean fanoutStopped =
        fanoutExecutor == null || fanoutExecutor.awaitTermination(SHUTDOWN_SECONDS, TimeUnit.SECONDS);
      boolean drainStopped = drainExecutor.awaitTermination(SHUTDOWN_SECONDS, TimeUnit.SECONDS);
      if (!fanoutStopped || !drainStopped) {
        throw new IllegalStateException(
          "Benchmark executor(s) did not terminate within " +
            SHUTDOWN_SECONDS +
            "s (fanoutStopped=" +
            fanoutStopped +
            ", drainStopped=" +
            drainStopped +
            ")"
        );
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Benchmark
  public int broadcast_decision() {
    return registry.broadcast(decisionFrame);
  }

  @Benchmark
  @Threads(8)
  public int broadcast_decision_8threads() {
    return registry.broadcast(decisionFrame);
  }

  @Benchmark
  public int broadcast_sync_excludeSelf() {
    return registry.broadcast(syncFrame, EXCLUDED_INSTANCE);
  }

  /** Always-ready stream observer that discards outbound frames without allocation. */
  private static final class NoOpObserver extends ServerCallStreamObserver<WireFrame> {

    @Override
    public void onNext(WireFrame value) {}

    @Override
    public void onError(Throwable t) {}

    @Override
    public void onCompleted() {}

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public void setOnCancelHandler(Runnable onCancelHandler) {}

    @Override
    public void setCompression(String compression) {}

    @Override
    public boolean isReady() {
      return true;
    }

    @Override
    public void setOnReadyHandler(Runnable onReadyHandler) {}

    @Override
    public void request(int count) {}

    @Override
    public void setMessageCompression(boolean enable) {}

    @Override
    public void disableAutoInboundFlowControl() {}
  }
}
