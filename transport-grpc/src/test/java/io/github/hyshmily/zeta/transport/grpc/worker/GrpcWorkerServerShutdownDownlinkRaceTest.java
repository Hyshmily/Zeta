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
package io.github.hyshmily.zeta.transport.grpc.worker;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Concurrent race test verifying {@code downlink()} vs {@code stopAccepting()}/{@code close()} leaves zero sessions. */
@ZetaIntegrationTest
class GrpcWorkerServerShutdownDownlinkRaceTest {

  private static final TransportTuning TUNING = new TransportTuning(
    1 << 20,
    64,
    1 << 20,
    256 * 1024,
    30_000L,
    10_000L,
    true,
    22_500L,
    0L
  );

  @Test
  void concurrentDownlinksAgainstCloseReturnUnavailableAndLeakNoSessions() throws Exception {
    runRace(false);
  }

  @Test
  void concurrentDownlinksAgainstStopAcceptingAndCloseLeakNoSessions() throws Exception {
    runRace(true);
  }

  private static void runRace(boolean stopBeforeClose) throws Exception {
    int callers = 6;
    ExecutorService pool = Executors.newFixedThreadPool(callers + 1, new ZetaThreadFactory("zeta-test-dl-race"));
    try {
      for (int round = 0; round < 10; round++) {
        String serverName = InProcessServerBuilder.generateName();
        GrpcWorkerServer server = GrpcWorkerServerTestAccess.inProcess(serverName, TUNING, "order", null, null);
        server.start();
        List<ManagedChannel> channels = new ArrayList<>(callers);
        List<CountDownLatch> terminated = new ArrayList<>(callers);
        List<AtomicReference<Throwable>> failures = new ArrayList<>(callers);
        try {
          CountDownLatch go = new CountDownLatch(1);
          List<Future<?>> tasks = new ArrayList<>(callers + 1);
          for (int i = 0; i < callers; i++) {
            ManagedChannel channel = InProcessChannelBuilder.forName(serverName)
              .directExecutor()
              .intercept(
                MetadataUtils.newAttachHeadersInterceptor(
                  TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, "app-" + i)
                )
              )
              .build();
            channels.add(channel);
            CountDownLatch done = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            terminated.add(done);
            failures.add(failure);
            tasks.add(
              pool.submit(() -> {
                awaitLatch(go);
                try {
                  ClientCalls.asyncServerStreamingCall(
                    channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
                    WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
                    observer(failure, done)
                  );
                } catch (NullPointerException grpcShutdownRace) {
                  // gRPC 1.85.1 ServerImpl.streamCreatedInternal can observe a released executor on InProcess shutdown.
                  if (grpcShutdownRace.getMessage() == null || !grpcShutdownRace.getMessage().contains("executor")) {
                    throw grpcShutdownRace;
                  }
                  done.countDown();
                }
              })
            );
          }
          tasks.add(
            pool.submit(() -> {
              awaitLatch(go);
              if (stopBeforeClose) {
                server.stopAccepting();
              }
              server.close();
            })
          );

          go.countDown();
          for (Future<?> task : tasks) {
            task.get(5, TimeUnit.SECONDS);
          }
          for (int i = 0; i < callers; i++) {
            assertThat(terminated.get(i).await(5, TimeUnit.SECONDS)).isTrue();
            Throwable error = failures.get(i).get();
            if (error != null) {
              assertThat(Status.fromThrowable(error).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
            }
          }
          assertThat(server.sessions().size()).isZero();

          // A downlink opened strictly after close() must be rejected with UNAVAILABLE.
          ManagedChannel late = InProcessChannelBuilder.forName(serverName)
            .directExecutor()
            .intercept(
              MetadataUtils.newAttachHeadersInterceptor(
                TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, "late")
              )
            )
            .build();
          channels.add(late);
          CountDownLatch lateDone = new CountDownLatch(1);
          AtomicReference<Throwable> lateError = new AtomicReference<>();
          ClientCalls.asyncServerStreamingCall(
            late.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
            WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
            observer(lateError, lateDone)
          );
          assertThat(lateDone.await(5, TimeUnit.SECONDS)).isTrue();
          assertThat(lateError.get()).isNotNull();
          assertThat(Status.fromThrowable(lateError.get()).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
          assertThat(server.sessions().size()).isZero();
        } finally {
          server.close();
          for (ManagedChannel channel : channels) {
            channel.shutdownNow();
            channel.awaitTermination(2, TimeUnit.SECONDS);
          }
        }
      }
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(2, TimeUnit.SECONDS);
    }
  }

  private static StreamObserver<WireFrame> observer(AtomicReference<Throwable> failure, CountDownLatch done) {
    return new StreamObserver<>() {
      @Override
      public void onNext(WireFrame frame) {}

      @Override
      public void onError(Throwable t) {
        failure.set(t);
        done.countDown();
      }

      @Override
      public void onCompleted() {
        done.countDown();
      }
    };
  }

  private static void awaitLatch(CountDownLatch latch) {
    try {
      latch.await(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
