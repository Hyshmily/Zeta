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

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.grpc.ManagedChannel;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/** Test-side access to the package-private transport seams of {@code app}. */
public final class TransportTestAccess {

  private TransportTestAccess() {}

  public static GrpcTransport forChannel(
    ManagedChannel channel,
    Consumer<WireFrame> listener,
    @Nullable ScheduledExecutorService reconnector,
    int maxFrameBytes
  ) {
    return GrpcTransport.forChannel(channel, listener, PrefixSubscription.WILDCARD, reconnector, maxFrameBytes);
  }

  public static GrpcTransport forChannel(
    ManagedChannel channel,
    Consumer<WireFrame> listener,
    PrefixSubscription initialSubscription,
    @Nullable ScheduledExecutorService reconnector,
    int maxFrameBytes
  ) {
    return GrpcTransport.forChannel(channel, listener, initialSubscription, reconnector, maxFrameBytes);
  }

  public static GrpcAppLinks createLinks(
    String appName,
    NodeIdentity identity,
    WorkerDiscovery discovery,
    Consumer<WireFrame> downlink,
    TransportTuning tuning,
    long refreshMillis,
    @Nullable Consumer<String> onNodeRemoved,
    @Nullable BiFunction<WorkerEndpoint, Consumer<WireFrame>, GrpcTransport> transportFactory,
    @Nullable ScheduledExecutorService scheduler,
    @Nullable ExecutorService callExecutor
  ) {
    return GrpcAppLinks.create(
      appName,
      ZetaAppProperties.DEFAULT_GROUP,
      identity,
      discovery,
      () -> PrefixSubscription.WILDCARD,
      downlink,
      tuning,
      refreshMillis,
      onNodeRemoved,
      transportFactory,
      scheduler,
      callExecutor
    );
  }
}
