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
package io.github.hyshmily.zeta.transport.grpc.app;

import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;

/**
 * Deterministic in-memory {@link ManagedChannel} double for driving {@link GrpcTransport} and
 * {@link GrpcReportSink} callbacks directly without threads or sleeps.
 */
final class FakeManagedChannel extends ManagedChannel {

  private final List<FakeClientCall<WireFrame, WireFrame>> downlinks = new ArrayList<>();
  private final List<FakeClientCall<WireFrame, TransportMethods.Ack>> uplinks = new ArrayList<>();
  private final AtomicInteger resetBackoffCalls = new AtomicInteger();
  private final AtomicInteger shutdownNowCalls = new AtomicInteger();
  private final AtomicInteger shutdownCalls = new AtomicInteger();

  private volatile ConnectivityState state = ConnectivityState.READY;
  private volatile boolean nextUplinkReady = true;
  private volatile @Nullable RuntimeException sendFailure;
  private volatile boolean terminated;
  private volatile boolean shutdown;

  void state(ConnectivityState state) {
    this.state = state;
  }

  void uplinkReady(boolean ready) {
    this.nextUplinkReady = ready;
    for (FakeClientCall<WireFrame, TransportMethods.Ack> call : uplinks) {
      call.ready(ready);
    }
  }

  void failSend(@Nullable RuntimeException failure) {
    this.sendFailure = failure;
  }

  int shutdownCalls() {
    return shutdownCalls.get();
  }

  int shutdownNowCalls() {
    return shutdownNowCalls.get();
  }

  int resetBackoffCalls() {
    return resetBackoffCalls.get();
  }

  List<FakeClientCall<WireFrame, TransportMethods.Ack>> uplinks() {
    return List.copyOf(uplinks);
  }

  List<FakeClientCall<WireFrame, WireFrame>> downlinks() {
    return List.copyOf(downlinks);
  }

  FakeClientCall<WireFrame, TransportMethods.Ack> latestUplink() {
    return uplinks.get(uplinks.size() - 1);
  }

  FakeClientCall<WireFrame, WireFrame> latestDownlink() {
    return downlinks.get(downlinks.size() - 1);
  }

  @Override
  @SuppressWarnings("unchecked")
  public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(MethodDescriptor<ReqT, RespT> method, CallOptions options) {
    if (TransportMethods.UPLINK.getFullMethodName().equals(method.getFullMethodName())) {
      FakeClientCall<WireFrame, TransportMethods.Ack> call = new FakeClientCall<>(nextUplinkReady, () -> sendFailure);
      uplinks.add(call);
      return (ClientCall<ReqT, RespT>) call;
    }
    FakeClientCall<WireFrame, WireFrame> call = new FakeClientCall<>(true, () -> null);
    downlinks.add(call);
    return (ClientCall<ReqT, RespT>) call;
  }

  @Override
  public String authority() {
    return "fake-worker";
  }

  @Override
  public ConnectivityState getState(boolean requestConnection) {
    return state;
  }

  @Override
  public void resetConnectBackoff() {
    resetBackoffCalls.incrementAndGet();
  }

  @Override
  public ManagedChannel shutdown() {
    shutdown = true;
    shutdownCalls.incrementAndGet();
    return this;
  }

  @Override
  public ManagedChannel shutdownNow() {
    shutdown = true;
    terminated = true;
    shutdownNowCalls.incrementAndGet();
    return this;
  }

  @Override
  public boolean isShutdown() {
    return shutdown;
  }

  @Override
  public boolean isTerminated() {
    return terminated;
  }

  @Override
  public boolean awaitTermination(long timeout, TimeUnit unit) {
    return terminated;
  }

  @FunctionalInterface
  private interface FailureSupplier {
    @Nullable
    RuntimeException get();
  }

  /** Recording {@link ClientCall} double exposing listener callbacks and outbound events. */
  static final class FakeClientCall<ReqT, RespT> extends ClientCall<ReqT, RespT> {

    private final List<ReqT> sent = new ArrayList<>();
    private final FailureSupplier sendFailure;
    private volatile boolean halfClosed;
    private volatile boolean cancelled;
    private volatile boolean ready;
    private volatile @Nullable Listener<RespT> listener;

    private FakeClientCall(boolean ready, FailureSupplier sendFailure) {
      this.ready = ready;
      this.sendFailure = sendFailure;
    }

    void ready(boolean ready) {
      this.ready = ready;
    }

    void fireOnReady() {
      Listener<RespT> target = listener;
      if (target != null) {
        target.onReady();
      }
    }

    List<ReqT> sent() {
      return List.copyOf(sent);
    }

    boolean halfClosed() {
      return halfClosed;
    }

    boolean cancelled() {
      return cancelled;
    }

    void deliver(RespT message) {
      Listener<RespT> target = listener;
      if (target != null) {
        target.onMessage(message);
      }
    }

    void closeFromServer(Status status) {
      Listener<RespT> target = listener;
      if (target != null) {
        target.onClose(status, new Metadata());
      }
    }

    @Override
    public void start(Listener<RespT> responseListener, Metadata headers) {
      this.listener = responseListener;
    }

    @Override
    public void request(int numMessages) {}

    @Override
    public void cancel(@Nullable String message, @Nullable Throwable cause) {
      this.cancelled = true;
    }

    @Override
    public void halfClose() {
      this.halfClosed = true;
    }

    @Override
    public void sendMessage(ReqT message) {
      RuntimeException failure = sendFailure.get();
      if (failure != null) {
        throw failure;
      }
      sent.add(message);
    }

    @Override
    public boolean isReady() {
      return ready;
    }
  }
}
