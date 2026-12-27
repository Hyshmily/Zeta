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
package io.github.hyshmily.zeta.worker.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.core.env.StandardEnvironment;

/** Unit tests for {@link TenantRuntimes} validation, multi-tenant rollback, and lookup guards. */
@ZetaUnitTest
class TenantRuntimesTest {

  @Test
  void rejectsCustomizedAppNameAndNullTenantSpecWhenTenantsAreConfigured() {
    WorkerProperties props = new WorkerProperties();
    props.getTenants().put("orders", new WorkerProperties.TenantSpec());
    ZetaAppProperties customApp = new ZetaAppProperties();
    customApp.setAppName("orders");
    TransportProperties transport = new TransportProperties();

    assertThatThrownBy(() -> TenantRuntimes.resolveTenantAuthTokens(props, customApp, transport))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("zeta.app-name must remain");

    WorkerProperties nullSpec = new WorkerProperties();
    nullSpec.getTenants().put("orders", null);
    assertThatThrownBy(() -> TenantRuntimes.resolveTenantAuthTokens(nullSpec, new ZetaAppProperties(), transport))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("must not be null");
  }

  @Test
  void rejectsCustomFrameSenderInMultiTenantModeAndClosesCreatedRuntimesOnPartialFailure() {
    WorkerProperties props = new WorkerProperties();
    WorkerProperties.TenantSpec valid = new WorkerProperties.TenantSpec();
    valid.setAuthTokens(List.of("tok-orders"));
    props.getTenants().put("orders", valid);

    TransportProperties transport = new TransportProperties();
    ZetaAppProperties app = new ZetaAppProperties();
    WorkerIdentity identity = new WorkerIdentity("w-1", 1L);
    CoolingWheels wheels = new CoolingWheels(2);
    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        0,
        TransportTuning.of(transport),
        Map.of("orders", List.of("tok-orders"), "cart", List.of()),
        null,
        null
      )
    ) {
      assertThatThrownBy(() ->
        TenantRuntimes.create(
          props,
          app,
          transport,
          new StandardEnvironment(),
          identity,
          server,
          frame -> 1,
          wheels,
          null
        )
      )
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Custom FrameSender");

      WorkerProperties.TenantSpec invalid = new WorkerProperties.TenantSpec();
      invalid.setMaxHotKeys(0);
      props.getTenants().put("cart", invalid);

      assertThatThrownBy(() ->
        TenantRuntimes.create(props, app, transport, new StandardEnvironment(), identity, server, null, wheels, null)
      )
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("max-hot-keys");
    }
  }

  @Test
  void soleRejectsMultipleTenantsAndRequireRejectsUnknownTenant() {
    WorkerProperties props = new WorkerProperties();
    props.getTenants().put("orders", new WorkerProperties.TenantSpec());
    props.getTenants().put("cart", new WorkerProperties.TenantSpec());

    TransportProperties transport = new TransportProperties();
    CoolingWheels wheels = new CoolingWheels(2);
    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        0,
        TransportTuning.of(transport),
        Map.of("orders", List.of(), "cart", List.of()),
        null,
        null
      );
      TenantRuntimes runtimes = TenantRuntimes.create(
        props,
        new ZetaAppProperties(),
        transport,
        new StandardEnvironment(),
        new WorkerIdentity("w-1", 1L),
        server,
        null,
        wheels,
        null
      )
    ) {
      assertThat(runtimes.size()).isEqualTo(2);
      assertThatThrownBy(runtimes::sole)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Expected 1 tenant runtime, found 2");
      assertThatIllegalArgumentException()
        .isThrownBy(() -> runtimes.require("missing"))
        .withMessageContaining("Unknown tenant: missing");
    }
  }
}
