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
package io.github.hyshmily.zeta.it.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.it.testkit.E2EWorker;
import io.github.hyshmily.zeta.it.testkit.ZetaE2ECluster;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/** Reconnect displacement for duplicate {@code instanceId} sessions in {@link io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry}. */
@ZetaIntegrationTest
class AppSessionDisplacementE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(5);

  @Test
  void displacesOldSessionWithoutCrossTalkOrLostLiveFrames() throws Exception {
    try (ZetaE2ECluster cluster = ZetaE2ECluster.builder().workers(1).apps(1).start()) {
      cluster.awaitConnected();
      E2EWorker worker = cluster.worker(0);
      String tenant = cluster.appName();
      String instanceId = "dup-inst";

      ManagedChannel oldChannel = channelFor(worker.serverName(), tenant, instanceId);
      ManagedChannel newChannel = channelFor(worker.serverName(), tenant, instanceId);
      try {
        RecordingStream oldStream = new RecordingStream();
        RecordingStream newStream = new RecordingStream();

        ClientCall<WireFrame, WireFrame> oldCall = oldChannel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT);
        ClientCalls.asyncServerStreamingCall(
          oldCall,
          WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
          oldStream
        );
        Await.until(() -> worker.server().sessions().size() == 2 && !oldStream.frames.isEmpty(), AWAIT_TIMEOUT);

        long openedBefore = worker.server().sessions().opened();
        ClientCall<WireFrame, WireFrame> newCall = newChannel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT);
        ClientCalls.asyncServerStreamingCall(
          newCall,
          WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
          newStream
        );
        Await.until(oldStream.completed::get, AWAIT_TIMEOUT);
        Await.until(() -> worker.server().sessions().opened() == openedBefore + 1L, AWAIT_TIMEOUT);
        assertThat(worker.server().sessions().size()).isEqualTo(2);

        int oldFrameCount = oldStream.frames.size();
        WireFrame live = WireCodec.encodeDecision(
          "displaced:live",
          DecisionKind.HOT,
          7L,
          worker.epoch(),
          7L,
          worker.nodeId()
        );
        worker.server().broadcast(live);
        Await.until(() -> newStream.hasDecisionKey("displaced:live"), AWAIT_TIMEOUT);
        assertThat(oldStream.frames).hasSize(oldFrameCount);

        oldCall.cancel("old-stream-cleanup", null);
        oldChannel.shutdownNow();
        oldChannel.awaitTermination(2, TimeUnit.SECONDS);
        WireFrame afterCancel = WireCodec.encodeDecision(
          "displaced:after",
          DecisionKind.HOT,
          8L,
          worker.epoch(),
          8L,
          worker.nodeId()
        );
        worker.server().broadcast(afterCancel);
        Await.until(() -> newStream.hasDecisionKey("displaced:after"), AWAIT_TIMEOUT);
        assertThat(worker.server().sessions().size()).isEqualTo(2);
        newCall.cancel("test-done", null);
      } finally {
        oldChannel.shutdownNow();
        newChannel.shutdownNow();
        oldChannel.awaitTermination(2, TimeUnit.SECONDS);
        newChannel.awaitTermination(2, TimeUnit.SECONDS);
      }
    }
  }

  private static ManagedChannel channelFor(String serverName, String tenant, String instanceId) {
    Metadata headers = TransportMethods.handshakeHeaders(tenant, ZetaAppProperties.DEFAULT_GROUP, instanceId);
    return InProcessChannelBuilder.forName(serverName)
      .directExecutor()
      .intercept(MetadataUtils.newAttachHeadersInterceptor(headers))
      .build();
  }

  private static final class RecordingStream implements StreamObserver<WireFrame> {

    private final List<WireFrame> frames = new CopyOnWriteArrayList<>();
    private final AtomicBoolean completed = new AtomicBoolean();

    boolean hasDecisionKey(String key) {
      return containsDecisionKey(frames, key);
    }

    private static boolean containsDecisionKey(List<WireFrame> candidates, String key) {
      for (WireFrame frame : candidates) {
        if (frame.tag() == WireFrame.TAG_BATCH) {
          List<WireFrame> inner = new CopyOnWriteArrayList<>();
          WireCodec.decodeFrameBatch(frame, inner::add);
          if (containsDecisionKey(inner, key)) {
            return true;
          }
        } else if (frame.tag() == WireFrame.TAG_DECISION) {
          var decoded = WireCodec.decodeDecision(frame);
          if (key.equals(decoded.key())) {
            return true;
          }
        }
      }
      return false;
    }

    @Override
    public void onNext(WireFrame value) {
      frames.add(value);
    }

    @Override
    public void onError(Throwable t) {
      completed.set(true);
    }

    @Override
    public void onCompleted() {
      completed.set(true);
    }
  }
}
