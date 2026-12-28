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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingScheduler;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.endpoint.ZetaWorkerEndpoint;
import io.grpc.stub.ServerCallStreamObserver;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Multi-tenant isolation, inheritance, conflict checks, shared cooling routing, and per-tenant reloads. */
@ZetaIntegrationTest
class WorkerMultiTenantTest {

  @TempDir
  Path tempDir;

  @Configuration(proxyBeanMethods = false)
  static class MeterConfig {

    @Bean(destroyMethod = "close")
    MeterRegistry meterRegistry() {
      return new SimpleMeterRegistry();
    }
  }

  private ApplicationContextRunner runner(String epochName) {
    return new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(WorkerAutoConfiguration.class))
      .withUserConfiguration(MeterConfig.class)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.transport.port=0",
        "zeta.transport.auth-tokens[0]=shared-tok",
        "zeta.worker.node-id=worker-mt",
        "zeta.worker.epoch-file=" + tempDir.resolve(epochName),
        "zeta.worker.max-hot-keys=64",
        "zeta.worker.defaults.hot-qps=10",
        "zeta.worker.defaults.cool-after=2s",
        "management.endpoints.web.exposure.include=health,zeta"
      );
  }

  @Test
  void rejectsNonDefaultAppNameAndInvalidTenantKeys() {
    runner("epoch-conflict")
      .withPropertyValues("zeta.app-name=order", "zeta.worker.tenants.cart.max-hot-keys=8")
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(IllegalStateException.class);
      });

    WorkerProperties invalid = new WorkerProperties();
    invalid.getTenants().put("bad tenant!", new WorkerProperties.TenantSpec());
    assertThat(invalid.isTenantsValid()).isFalse();

    WorkerProperties shortWindow = new WorkerProperties();
    WorkerProperties.TenantSpec spec = new WorkerProperties.TenantSpec();
    spec.setWindow(Duration.ofMillis(50));
    shortWindow.getTenants().put("ok-tenant", spec);
    assertThat(shortWindow.isTenantsValid()).isFalse();

    assertThatThrownBy(() ->
      DetectionSettings.ofTenant("bad/key", new WorkerProperties(), new WorkerProperties.TenantSpec())
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("bad/key");
  }

  @Test
  @SuppressWarnings("unchecked")
  void isolatesRuntimesMetersTokensReloadsAndSharedCoolingTargets() throws IOException {
    Path ordersRules = tempDir.resolve("orders-rules.yml");
    Files.writeString(
      ordersRules,
      """
      zeta:
        transport:
          auth-tokens:
            - "orders-tok"
        worker:
          defaults:
            hot-qps: 5
            cool-after: 1s
      """,
      StandardCharsets.UTF_8
    );

    runner("epoch-mt")
      .withPropertyValues(
        "zeta.app-name=" + ZetaAppProperties.DEFAULT_APP_NAME,
        "zeta.worker.tenants.orders.rules-file=" + ordersRules,
        "zeta.worker.tenants.orders.max-hot-keys=16",
        "zeta.worker.tenants.cart.defaults.hot-qps=2",
        "zeta.worker.tenants.cart.defaults.cool-qps=1",
        "zeta.worker.tenants.cart.defaults.cool-for=10s"
      )
      .run(context -> {
        assertThat(context).hasNotFailed();
        GrpcWorkerServer server = context.getBean(GrpcWorkerServer.class);
        TenantRuntimes runtimes = context.getBean(TenantRuntimes.class);
        MeterRegistry meters = context.getBean(MeterRegistry.class);
        ZetaWorkerEndpoint endpoint = context.getBean(ZetaWorkerEndpoint.class);

        // Per-tenant rules-file loads initial auth tokens and rules at cold start.
        assertThat(server.tenants()).containsExactlyInAnyOrder("orders", "cart");
        assertThat(server.verifyAuthToken("orders", "orders-tok")).isTrue();
        assertThat(server.verifyAuthToken("orders", "shared-tok")).isFalse();
        assertThat(server.verifyAuthToken("cart", "shared-tok")).isTrue();
        assertThat(server.verifyAuthToken("cart", "orders-tok")).isFalse();

        // Tenant without explicit rules-file must not watch global additional-location.
        TenantRuntime orders = runtimes.require("orders");
        TenantRuntime cart = runtimes.require("cart");
        assertThat(orders.reloader().sourcePath()).isEqualTo(ordersRules.toAbsolutePath().normalize());
        assertThat(cart.reloader().sourcePath()).isNull();

        // Verify inherited maxHotKeys, cold-started file rules (reloadCount == 0), and inline cart overrides.
        assertThat(orders.settings().maxHotKeys()).isEqualTo(16);
        assertThat(cart.settings().maxHotKeys()).isEqualTo(64);
        assertThat(orders.settings().ruleSet().defaultRule().hotCount()).isEqualTo(5L);
        assertThat(orders.rules().reloadCount()).isZero();
        assertThat(cart.settings().ruleSet().defaultRule().hotCount()).isEqualTo(2L);

        // Verify per-tenant app tags across detection and session meters.
        for (String tenant : List.of("orders", "cart")) {
          assertThat(meters.find("zeta.worker.sessions.active").tag("app", tenant).gauge()).isNotNull();
          assertThat(meters.find("zeta.worker.reports.window.total").tag("app", tenant).gauge()).isNotNull();
          assertThat(meters.find("zeta.worker.hot.active").tag("app", tenant).gauge()).isNotNull();
          assertThat(meters.find("zeta.worker.hot.capacity").tag("app", tenant).gauge()).isNotNull();
        }

        // Open one session per tenant so HOT decisions are delivered rather than aborted undelivered.
        RecordingObserver ordersObserver = new RecordingObserver();
        RecordingObserver cartObserver = new RecordingObserver();
        server.sessions("orders").open("orders-1", ordersObserver, null, 8, 1024, Runnable::run);
        server.sessions("cart").open("cart-1", cartObserver, null, 8, 1024, Runnable::run);

        // Verify shared CoolingWheels routes each tenant's HE entry back to its own registry and dispatcher.
        CoolingWheels wheels = context.getBean(CoolingWheels.class);
        assertThat(context.getBean(CoolingScheduler.class)).isNotNull();
        long slice = orders.pipeline().sliceIndex(TimeSource.monotonicMillis());
        orders.pipeline().onReport("shared-key", 10L, slice);
        cart.pipeline().onReport("shared-key", 5L, slice);
        HE orderEntry = orders.registry().entry("shared-key");
        HE cartEntry = cart.registry().entry("shared-key");
        assertThat(orderEntry).isNotNull();
        assertThat(cartEntry).isNotNull();
        assertThat(orderEntry.binding().coolingTarget().registry()).isSameAs(orders.registry());
        assertThat(cartEntry.binding().coolingTarget().registry()).isSameAs(cart.registry());
        assertThat(wheels.scheduledCount()).isEqualTo(2);

        // Wait for orders' 1s fixed-expire rule to cool and dispatch COOL while cart receives only HOT.
        Await.until(() -> ordersObserver.kinds.contains(DecisionKind.HOT), Duration.ofSeconds(5));
        Await.until(() -> cartObserver.kinds.contains(DecisionKind.HOT), Duration.ofSeconds(5));
        Await.until(() -> !orders.registry().isHot("shared-key"), Duration.ofSeconds(5));
        Await.until(() -> ordersObserver.kinds.contains(DecisionKind.COOL), Duration.ofSeconds(5));
        assertThat(ordersObserver.kinds).containsExactly(DecisionKind.HOT, DecisionKind.COOL);
        assertThat(cart.registry().isHot("shared-key")).isTrue();
        assertThat(cartObserver.kinds).containsExactly(DecisionKind.HOT);

        // Multi-tenant actuator routing.
        Map<String, Object> all = endpoint.info(null, null, null);
        assertThat((Map<String, Object>) all.get("tenants")).containsOnlyKeys("orders", "cart");
        assertThatThrownBy(() -> endpoint.info(null, "shared-key", null)).isInstanceOf(
          InvalidEndpointRequestException.class
        );
        assertThatThrownBy(() -> endpoint.info(null, null, 5)).isInstanceOf(InvalidEndpointRequestException.class);
        assertThatThrownBy(() -> endpoint.info("missing", null, null)).isInstanceOf(
          InvalidEndpointRequestException.class
        );
        assertThat(endpoint.info("cart", "shared-key", null)).containsEntry("hot", true);

        // Tenant reload updates only orders' rules and auth tokens.
        Files.writeString(
          ordersRules,
          """
          zeta:
            transport:
              auth-tokens:
                - "orders-rotated"
            worker:
              defaults:
                hot-qps: 20
                cool-after: 2s
          """,
          StandardCharsets.UTF_8
        );
        Map<String, Object> reloaded = endpoint.reload("orders", "orders-tok");
        assertThat(reloaded).containsEntry("appName", "orders").containsEntry("reloaded", true);
        assertThat(orders.rules().ruleSet().defaultRule().hotCount()).isEqualTo(20L);
        assertThat(server.verifyAuthToken("orders", "orders-rotated")).isTrue();
        assertThat(server.verifyAuthToken("orders", "orders-tok")).isFalse();
        assertThat(server.verifyAuthToken("cart", "shared-tok")).isTrue();
        assertThatThrownBy(() -> endpoint.reload(null, "shared-tok")).isInstanceOf(
          InvalidEndpointRequestException.class
        );
      });
  }

  @Test
  void loadsSingleTenantExplicitRulesFileAtStartupAndFailsFastOnInvalidFile() throws IOException {
    Path validRules = tempDir.resolve("single-rules.yml");
    Files.writeString(
      validRules,
      """
      zeta:
        transport:
          auth-tokens:
            - "single-file-tok"
        worker:
          defaults:
            hot-qps: 7
            cool-after: 2s
          rules:
            - id: sku
              match: "sku:*"
              hot-qps: 3
              cool-after: 2s
      """,
      StandardCharsets.UTF_8
    );

    runner("epoch-single-file")
      .withPropertyValues("zeta.app-name=catalog", "zeta.worker.rules-file=" + validRules)
      .run(context -> {
        assertThat(context).hasNotFailed();
        GrpcWorkerServer server = context.getBean(GrpcWorkerServer.class);
        TenantRuntime runtime = context.getBean(TenantRuntimes.class).sole();
        ZetaWorkerEndpoint endpoint = context.getBean(ZetaWorkerEndpoint.class);

        assertThat(runtime.settings().ruleSet().defaultRule().hotCount()).isEqualTo(7L);
        assertThat(runtime.rules().ruleCount()).isEqualTo(1);
        assertThat(runtime.rules().reloadCount()).isZero();
        assertThat(server.verifyAuthToken("single-file-tok")).isTrue();
        assertThat(server.verifyAuthToken("shared-tok")).isFalse();
        assertThat(endpoint.reload(null, "single-file-tok")).containsEntry("reloaded", false);
      });

    Path invalidRules = tempDir.resolve("invalid-rules.yml");
    Files.writeString(invalidRules, "zeta:\n  worker:\n    defaults:\n      hot-qps: 0\n", StandardCharsets.UTF_8);
    runner("epoch-single-invalid")
      .withPropertyValues("zeta.app-name=catalog", "zeta.worker.rules-file=" + invalidRules)
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(IllegalStateException.class);
      });

    Path identityWithoutMtls = tempDir.resolve("identity-no-mtls.yml");
    Files.writeString(
      identityWithoutMtls,
      """
      zeta:
        transport:
          tls:
            allowed-client-identities:
              - "dns:app.svc"
      """,
      StandardCharsets.UTF_8
    );
    runner("epoch-single-mtls-fail")
      .withPropertyValues("zeta.app-name=catalog", "zeta.worker.rules-file=" + identityWithoutMtls)
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(IllegalStateException.class);
      });

    Path missingRules = tempDir.resolve("missing-rules.yml");
    runner("epoch-single-missing")
      .withPropertyValues("zeta.app-name=catalog", "zeta.worker.rules-file=" + missingRules)
      .run(context -> {
        assertThat(context).hasNotFailed();
        TenantRuntime runtime = context.getBean(TenantRuntimes.class).sole();
        assertThat(runtime.settings().ruleSet().defaultRule().hotCount()).isEqualTo(10L);
        assertThat(runtime.reloader().sourcePath()).isEqualTo(missingRules.toAbsolutePath().normalize());
      });
  }

  @Test
  void warnsOnlyForUnprotectedMultiTenantMtlsTenants() {
    Logger logger = (Logger) LoggerFactory.getLogger(WorkerAutoConfiguration.class);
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
      Map<String, GrpcWorkerServer.TenantAccess> sharedTokensNoAllowlist = Map.of(
        "orders",
        new GrpcWorkerServer.TenantAccess(List.of("shared"), List.of()),
        "cart",
        new GrpcWorkerServer.TenantAccess(List.of("shared"), List.of())
      );
      WorkerAutoConfiguration.GrpcWorkerTransportConfiguration.warnUnprotectedMultiTenantMtls(
        sharedTokensNoAllowlist,
        true
      );
      assertThat(warnings).hasSize(1);
      assertThat(warnings.get(0)).contains("orders", "cart").contains("allowed-client-identities");

      warnings.clear();
      WorkerAutoConfiguration.GrpcWorkerTransportConfiguration.warnUnprotectedMultiTenantMtls(
        sharedTokensNoAllowlist,
        false
      );
      assertThat(warnings).isEmpty();

      Map<String, GrpcWorkerServer.TenantAccess> distinctTokens = Map.of(
        "orders",
        new GrpcWorkerServer.TenantAccess(List.of("tok-orders", "tok-orders"), List.of()),
        "cart",
        new GrpcWorkerServer.TenantAccess(List.of("tok-cart"), List.of())
      );
      WorkerAutoConfiguration.GrpcWorkerTransportConfiguration.warnUnprotectedMultiTenantMtls(distinctTokens, true);
      assertThat(warnings).isEmpty();

      Map<String, GrpcWorkerServer.TenantAccess> allowlisted = Map.of(
        "orders",
        new GrpcWorkerServer.TenantAccess(List.of(), List.of("dns:orders.svc")),
        "cart",
        new GrpcWorkerServer.TenantAccess(List.of(), List.of("uri:spiffe://cluster.local/ns/cart/sa/app"))
      );
      WorkerAutoConfiguration.GrpcWorkerTransportConfiguration.warnUnprotectedMultiTenantMtls(allowlisted, true);
      assertThat(warnings).isEmpty();
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  private static final class RecordingObserver extends ServerCallStreamObserver<WireFrame> {

    final List<DecisionKind> kinds = new CopyOnWriteArrayList<>();

    @Override
    public void onNext(WireFrame value) {
      if (value.tag() == WireFrame.TAG_BATCH) {
        WireCodec.decodeFrameBatch(value, this::onNext);
        return;
      }
      if (value.tag() == WireFrame.TAG_DECISION) {
        WorkerDecision decoded = WireCodec.decodeDecision(value, app -> true);
        if (decoded != null) {
          kinds.add(decoded.stamp().kind());
        }
      }
    }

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
