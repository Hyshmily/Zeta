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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.StandardEnvironment;

/** Unit tests for {@link TenantRuntimes} validation, multi-tenant rollback, and lookup guards. */
@ZetaUnitTest
class TenantRuntimesTest {

  @TempDir
  Path tempDir;

  @Test
  void rejectsCustomizedAppNameAndNullTenantSpecWhenTenantsAreConfigured() {
    WorkerProperties props = new WorkerProperties();
    props.getTenants().put("orders", new WorkerProperties.TenantSpec());
    ZetaAppProperties customApp = new ZetaAppProperties();
    customApp.setAppName("orders");
    TransportProperties transport = new TransportProperties();

    assertThatThrownBy(() -> TenantRuntimes.resolveTenantAccess(props, customApp, transport))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("zeta.app-name must remain");

    WorkerProperties nullSpec = new WorkerProperties();
    nullSpec.getTenants().put("orders", null);
    assertThatThrownBy(() -> TenantRuntimes.resolveTenantAccess(nullSpec, new ZetaAppProperties(), transport))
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
        new GrpcWorkerServer.Config(
          0,
          "default",
          TransportTuning.of(transport),
          null,
          null,
          Map.of(
            "orders",
            new GrpcWorkerServer.TenantAccess(List.of("tok-orders"), List.of()),
            "cart",
            new GrpcWorkerServer.TenantAccess(List.of(), List.of())
          ),
          null,
          null,
          null,
          null
        )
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
          null,
          new ManualScheduledExecutor(),
          new ManualScheduledExecutor()
        )
      )
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Custom FrameSender");

      WorkerProperties.TenantSpec invalid = new WorkerProperties.TenantSpec();
      invalid.setMaxHotKeys(0);
      props.getTenants().put("cart", invalid);

      assertThatThrownBy(() ->
        TenantRuntimes.create(
          props,
          app,
          transport,
          new StandardEnvironment(),
          identity,
          server,
          null,
          wheels,
          null,
          new ManualScheduledExecutor(),
          new ManualScheduledExecutor()
        )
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
        new GrpcWorkerServer.Config(
          0,
          "default",
          TransportTuning.of(transport),
          null,
          null,
          Map.of(
            "orders",
            new GrpcWorkerServer.TenantAccess(List.of(), List.of()),
            "cart",
            new GrpcWorkerServer.TenantAccess(List.of(), List.of())
          ),
          null,
          null,
          null,
          null
        )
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
        null,
        new ManualScheduledExecutor(),
        new ManualScheduledExecutor()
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

  @Test
  void resolvesTenantAccessWithInheritanceAndPerTenantOverrides() {
    TransportProperties transport = new TransportProperties();
    transport.setAuthTokens(List.of("shared-tok"));
    transport.getTls().setAllowedClientIdentities(List.of("dns:*.shared.svc"));

    WorkerProperties single = new WorkerProperties();
    ZetaAppProperties app = new ZetaAppProperties();
    app.setAppName("solo");
    Map<String, GrpcWorkerServer.TenantAccess> singleAccess = TenantRuntimes.resolveTenantAccess(
      single,
      app,
      transport
    );
    assertThat(singleAccess).containsOnlyKeys("solo");
    assertThat(singleAccess.get("solo")).isEqualTo(
      new GrpcWorkerServer.TenantAccess(List.of("shared-tok"), List.of("dns:*.shared.svc"))
    );

    WorkerProperties multi = new WorkerProperties();
    WorkerProperties.TenantSpec orders = new WorkerProperties.TenantSpec();
    orders.setAllowedClientIdentities(List.of("uri:spiffe://cluster.local/ns/orders/sa/app"));
    multi.getTenants().put("orders", orders);
    multi.getTenants().put("cart", new WorkerProperties.TenantSpec());

    Map<String, GrpcWorkerServer.TenantAccess> multiAccess = TenantRuntimes.resolveTenantAccess(
      multi,
      new ZetaAppProperties(),
      transport
    );
    assertThat(multiAccess.get("orders")).isEqualTo(
      new GrpcWorkerServer.TenantAccess(List.of("shared-tok"), List.of("uri:spiffe://cluster.local/ns/orders/sa/app"))
    );
    assertThat(multiAccess.get("cart")).isEqualTo(
      new GrpcWorkerServer.TenantAccess(List.of("shared-tok"), List.of("dns:*.shared.svc"))
    );

    WorkerProperties invalid = new WorkerProperties();
    WorkerProperties.TenantSpec bad = new WorkerProperties.TenantSpec();
    bad.setAllowedClientIdentities(List.of("uri:*"));
    invalid.getTenants().put("orders", bad);
    assertThatThrownBy(() -> TenantRuntimes.resolveTenantAccess(invalid, new ZetaAppProperties(), transport))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("orders.allowed-client-identities");
  }

  @Test
  void resolvesStartupAccessOverridesFromExplicitRulesFilesInSingleAndMultiTenantModes() throws IOException {
    TransportProperties transport = new TransportProperties();
    transport.setAuthTokens(List.of("shared-tok"));
    transport.getTls().setAllowedClientIdentities(List.of("dns:*.shared.svc"));

    Path singleFile = tempDir.resolve("single-access.yml");
    Files.writeString(
      singleFile,
      """
      zeta:
        transport:
          auth-tokens:
            - "file-tok"
      """,
      StandardCharsets.UTF_8
    );
    WorkerProperties single = new WorkerProperties();
    single.setRulesFile(singleFile.toString());
    ZetaAppProperties app = new ZetaAppProperties();
    app.setAppName("solo");
    assertThat(TenantRuntimes.resolveTenantAccess(single, app, transport).get("solo")).isEqualTo(
      new GrpcWorkerServer.TenantAccess(List.of("file-tok"), List.of("dns:*.shared.svc"))
    );

    Path ordersFile = tempDir.resolve("orders-access.yml");
    Files.writeString(
      ordersFile,
      """
      zeta:
        transport:
          auth-tokens:
            - "orders-file-tok"
          tls:
            allowed-client-identities: []
      """,
      StandardCharsets.UTF_8
    );
    WorkerProperties multi = new WorkerProperties();
    WorkerProperties.TenantSpec orders = new WorkerProperties.TenantSpec();
    orders.setRulesFile(ordersFile.toString());
    WorkerProperties.TenantSpec cart = new WorkerProperties.TenantSpec();
    cart.setRulesFile(tempDir.resolve("missing-cart.yml").toString());
    multi.getTenants().put("orders", orders);
    multi.getTenants().put("cart", cart);

    Map<String, GrpcWorkerServer.TenantAccess> resolved = TenantRuntimes.resolveTenantAccess(
      multi,
      new ZetaAppProperties(),
      transport
    );
    assertThat(resolved.get("orders")).isEqualTo(
      new GrpcWorkerServer.TenantAccess(List.of("orders-file-tok"), List.of())
    );
    assertThat(resolved.get("cart")).isEqualTo(
      new GrpcWorkerServer.TenantAccess(List.of("shared-tok"), List.of("dns:*.shared.svc"))
    );

    Path brokenFile = tempDir.resolve("broken-access.yml");
    Files.writeString(
      brokenFile,
      """
      zeta:
        transport:
          tls:
            allowed-client-identities:
              - "uri:*"
      """,
      StandardCharsets.UTF_8
    );
    WorkerProperties broken = new WorkerProperties();
    broken.setRulesFile(brokenFile.toString());
    assertThatThrownBy(() -> TenantRuntimes.resolveTenantAccess(broken, app, transport))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("allowed-client-identities");
  }

  @Test
  void emitsStartupWarningsAgainstEffectiveRulesFileInsteadOfDiscardedInlineRules() throws IOException {
    Path file = tempDir.resolve("narrow-hysteresis.yml");
    Files.writeString(
      file,
      """
      zeta:
        worker:
          defaults:
            hot-qps: 100
            cool-qps: 95
            cool-for: 2s
      """,
      StandardCharsets.UTF_8
    );

    WorkerProperties props = new WorkerProperties();
    props.setRulesFile(file.toString());
    // Inline rule would trigger low-threshold warning if evaluated before rules-file override.
    props.getDefaults().setHotQps(5);
    props.getDefaults().setCoolQps(1);

    Logger logger = (Logger) LoggerFactory.getLogger(DetectionSettings.class);
    String ownerThread = Thread.currentThread().getName();
    List<String> warnings = new CopyOnWriteArrayList<>();
    AppenderBase<ILoggingEvent> appender = new AppenderBase<>() {
      @Override
      protected void append(ILoggingEvent event) {
        if (ownerThread.equals(event.getThreadName()) && event.getLevel().isGreaterOrEqual(Level.WARN)) {
          warnings.add(event.getFormattedMessage());
        }
      }
    };
    appender.start();
    logger.addAppender(appender);
    try {
      TenantRuntimes.resolveStartup(props, new ZetaAppProperties(), new TransportProperties(), null);
      assertThat(warnings).anyMatch(msg -> msg.contains("hysteresis band is very narrow"));
      assertThat(warnings).noneMatch(msg -> msg.contains("single bursts may flap near threshold"));
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }
}
