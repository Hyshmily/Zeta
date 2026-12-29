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

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.grpc.ServerBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/** Test-side access to the package-private server-builder seam of {@link GrpcWorkerServer}. */
public final class GrpcWorkerServerTestAccess {

  private GrpcWorkerServerTestAccess() {}

  public static GrpcWorkerServer inProcess(
    String serverName,
    TransportTuning tuning,
    String appName,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor
  ) {
    return create(tuning, appName, () -> InProcessServerBuilder.forName(serverName), callExecutor, drainExecutor);
  }

  public static GrpcWorkerServer inProcess(
    String serverName,
    TransportTuning tuning,
    Map<String, List<String>> tenantAuthTokens,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor
  ) {
    Map<String, GrpcWorkerServer.TenantAccess> access = new LinkedHashMap<>(tenantAuthTokens.size());
    for (Map.Entry<String, List<String>> entry : tenantAuthTokens.entrySet()) {
      access.put(entry.getKey(), new GrpcWorkerServer.TenantAccess(entry.getValue(), List.of()));
    }
    return new GrpcWorkerServer(
      new GrpcWorkerServer.Config(
        0,
        ZetaAppProperties.DEFAULT_GROUP,
        tuning,
        null,
        null,
        access,
        () -> InProcessServerBuilder.forName(serverName),
        callExecutor,
        drainExecutor,
        null
      )
    );
  }

  public static GrpcWorkerServer create(
    TransportTuning tuning,
    String appName,
    Supplier<ServerBuilder<?>> serverBuilderFactory,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor
  ) {
    return create(
      tuning,
      ZetaAppProperties.DEFAULT_GROUP,
      appName,
      List.of(),
      serverBuilderFactory,
      callExecutor,
      drainExecutor
    );
  }

  public static GrpcWorkerServer create(
    TransportTuning tuning,
    String group,
    String appName,
    List<String> authTokens,
    Supplier<ServerBuilder<?>> serverBuilderFactory,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor
  ) {
    return new GrpcWorkerServer(
      new GrpcWorkerServer.Config(
        0,
        group,
        tuning,
        null,
        null,
        Map.of(appName, new GrpcWorkerServer.TenantAccess(authTokens, List.of())),
        serverBuilderFactory,
        callExecutor,
        drainExecutor,
        null
      )
    );
  }
}
