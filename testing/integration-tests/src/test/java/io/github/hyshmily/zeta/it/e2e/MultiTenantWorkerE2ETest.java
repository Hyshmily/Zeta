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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaRuntimeAutoConfiguration;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.app.ZetaGrpcTransportAutoConfiguration;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.config.TenantRuntime;
import io.github.hyshmily.zeta.worker.config.TenantRuntimes;
import io.github.hyshmily.zeta.worker.config.WorkerAutoConfiguration;
import io.github.hyshmily.zeta.worker.endpoint.ZetaWorkerEndpoint;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Verifies multi-tenant Worker authentication, hot-key isolation, sync isolation, endpoint, and reloads. */
@ZetaIntegrationTest
class MultiTenantWorkerE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(6);
  private static final String CATALOG_TOKEN = "catalog-secret";
  private static final String ORDERS_TOKEN = "orders-secret";

  private static final String INITIAL_ORDERS_RULES = """
  zeta:
    worker:
      defaults:
        hot-qps: 5
        cool-qps: 1
        cool-for: 2s
  """;

  private static final String UPDATED_ORDERS_RULES = """
  zeta:
    worker:
      defaults:
        hot-qps: 5
        cool-qps: 1
        cool-for: 2s
      rules:
        - id: vip
          match: "vip:*"
          hot-qps: 3
          cool-qps: 1
          cool-for: 2s
  """;

  private static final String CATALOG_RULES = """
  zeta:
    worker:
      defaults:
        hot-qps: 20
        cool-qps: 2
        cool-for: 2s
  """;

  @TempDir
  Path tempDir;

  @Configuration(proxyBeanMethods = false)
  static class MetricsConfig {

    @Bean(destroyMethod = "close")
    MeterRegistry meterRegistry() {
      return new SimpleMeterRegistry();
    }
  }

  @Test
  void isolatesAuthHotKeysSyncRelayEndpointAndReloadsPerTenant() {
    Path ordersRules = tempDir.resolve("orders-rules.yml");
    Path catalogRules = tempDir.resolve("catalog-rules.yml");
    write(ordersRules, INITIAL_ORDERS_RULES);
    write(catalogRules, CATALOG_RULES);

    ApplicationContextRunner workerRunner = new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(WorkerAutoConfiguration.class))
      .withUserConfiguration(MetricsConfig.class)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.transport.port=0",
        "zeta.worker.node-id=worker-mt",
        "zeta.worker.epoch-file=" + tempDir.resolve("epoch-mt"),
        "zeta.worker.heartbeat-interval=100ms",
        "zeta.worker.window=1s",
        "zeta.worker.warmup-duration=0s",
        "management.endpoints.web.exposure.include=zeta",
        "zeta.worker.tenants.orders.auth-tokens[0]=" + ORDERS_TOKEN,
        "zeta.worker.tenants.orders.rules-file=" + ordersRules,
        "zeta.worker.tenants.orders.defaults.hot-qps=5",
        "zeta.worker.tenants.orders.defaults.cool-qps=1",
        "zeta.worker.tenants.orders.defaults.cool-for=2s",
        "zeta.worker.tenants.catalog.auth-tokens[0]=" + CATALOG_TOKEN,
        "zeta.worker.tenants.catalog.rules-file=" + catalogRules,
        "zeta.worker.tenants.catalog.defaults.hot-qps=20",
        "zeta.worker.tenants.catalog.defaults.cool-qps=2",
        "zeta.worker.tenants.catalog.defaults.cool-for=2s"
      );

    workerRunner.run(workerCtx -> {
      assertThat(workerCtx).hasNotFailed();
      GrpcWorkerServer server = workerCtx.getBean(GrpcWorkerServer.class);
      TenantRuntimes runtimes = workerCtx.getBean(TenantRuntimes.class);
      ZetaWorkerEndpoint endpoint = workerCtx.getBean(ZetaWorkerEndpoint.class);
      TenantRuntime ordersRuntime = runtimes.require("orders");
      TenantRuntime catalogRuntime = runtimes.require("catalog");
      int port = server.port();

      assertThat(probeDownlink(port, "billing", "rogue", ORDERS_TOKEN)).isEqualTo(Status.Code.PERMISSION_DENIED);
      assertThat(probeDownlink(port, "catalog", "rogue", ORDERS_TOKEN)).isEqualTo(Status.Code.UNAUTHENTICATED);
      assertThat(probeDownlink(port, "orders", "rogue", CATALOG_TOKEN)).isEqualTo(Status.Code.UNAUTHENTICATED);

      appRunner("orders", port, ORDERS_TOKEN, "orders-0", 1).run(orders0Ctx -> {
        assertThat(orders0Ctx).hasNotFailed();
        appRunner("orders", port, ORDERS_TOKEN, "orders-1", 2).run(orders1Ctx -> {
          assertThat(orders1Ctx).hasNotFailed();
          appRunner("catalog", port, CATALOG_TOKEN, "catalog-0", 3).run(catalogCtx -> {
            assertThat(catalogCtx).hasNotFailed();

            HealthView orders0Health = orders0Ctx.getBean(HealthView.class);
            HealthView orders1Health = orders1Ctx.getBean(HealthView.class);
            HealthView catalogHealth = catalogCtx.getBean(HealthView.class);
            Zeta orders0 = orders0Ctx.getBean(Zeta.class);
            Zeta orders1 = orders1Ctx.getBean(Zeta.class);
            Zeta catalog = catalogCtx.getBean(Zeta.class);

            Await.until(
              () ->
                server.sessions("orders").size() == 2 &&
                server.sessions("catalog").size() == 1 &&
                orders0Health.isClusterHealthy() &&
                orders1Health.isClusterHealthy() &&
                catalogHealth.isClusterHealthy(),
              AWAIT_TIMEOUT
            );

            orders0.tag("shared:sku", 10L);
            Await.until(
              () -> ordersRuntime.registry().isHot("shared:sku") && orders0.detector().isClusterHot("shared:sku"),
              AWAIT_TIMEOUT
            );
            assertThat(catalogRuntime.registry().isHot("shared:sku")).isFalse();
            assertThat(catalog.detector().isClusterHot("shared:sku")).isFalse();

            orders0.put("item:1", "orders-v1");
            orders1.put("item:1", "orders-v1");
            catalog.put("item:1", "catalog-v1");
            awaitNextWallTick();

            sendSyncFromOrders(port, "orders", "orders-spoof", ORDERS_TOKEN, "item:1");
            orders0.invalidate("item:1");
            Await.until(() -> orders1.peek("item:1") == null, AWAIT_TIMEOUT);
            assertThat((Object) catalog.peek("item:1")).isEqualTo("catalog-v1");

            Map<String, Object> allTenants = endpoint.info(null, null, null);
            assertThat(asMap(allTenants.get("tenants"))).containsOnlyKeys("orders", "catalog");
            Map<String, Object> ordersSummary = endpoint.info("orders", null, null);
            Map<String, Object> catalogSummary = endpoint.info("catalog", null, null);
            assertThat(asMap(ordersSummary.get("identity")).get("appName")).isEqualTo("orders");
            assertThat(asMap(ordersSummary.get("sessions")).get("active")).isEqualTo(2);
            assertThat(asMap(ordersSummary.get("hot")).get("active")).isEqualTo(1);
            assertThat(asMap(catalogSummary.get("identity")).get("appName")).isEqualTo("catalog");
            assertThat(asMap(catalogSummary.get("sessions")).get("active")).isEqualTo(1);
            assertThat(asMap(catalogSummary.get("hot")).get("active")).isEqualTo(0);

            String catalogHashBefore = catalogRuntime.rules().hash();
            long catalogReloadsBefore = catalogRuntime.rules().reloadCount();
            write(ordersRules, UPDATED_ORDERS_RULES);

            assertThatThrownBy(() -> endpoint.reload("orders", CATALOG_TOKEN)).isInstanceOf(
              InvalidEndpointRequestException.class
            );
            Map<String, Object> reloadResult = endpoint.reload("orders", ORDERS_TOKEN);
            assertThat(reloadResult.get("appName")).isEqualTo("orders");
            assertThat(reloadResult.get("reloaded")).isEqualTo(true);
            assertThat(ordersRuntime.rules().resolveRule("vip:1").id()).isEqualTo("vip");
            assertThat(catalogRuntime.rules().hash()).isEqualTo(catalogHashBefore);
            assertThat(catalogRuntime.rules().reloadCount()).isEqualTo(catalogReloadsBefore);
          });
        });
      });
    });
  }

  private static ApplicationContextRunner appRunner(
    String appName,
    int port,
    String token,
    String instanceId,
    int nodeId
  ) {
    return new ApplicationContextRunner()
      .withConfiguration(
        AutoConfigurations.of(
          ZetaRuntimeAutoConfiguration.class,
          ZetaAutoConfiguration.class,
          ZetaClusterAutoConfiguration.class,
          ZetaGrpcTransportAutoConfiguration.class
        )
      )
      .withPropertyValues(
        "zeta.worker.enabled=false",
        "zeta.app-name=" + appName,
        "zeta.cluster.enabled=true",
        "zeta.workers[0]=127.0.0.1:" + port,
        "zeta.transport.auth-tokens[0]=" + token,
        "zeta.cluster.instance-id=" + instanceId,
        "zeta.cluster.node-id=" + nodeId,
        "zeta.report.interval=20ms",
        "zeta.cluster.heartbeat-timeout=5000ms"
      );
  }

  private static Status.Code probeDownlink(int port, String appName, String instanceId, @Nullable String token) {
    Metadata headers = TransportMethods.handshakeHeaders(appName, ZetaAppProperties.DEFAULT_GROUP, instanceId);
    if (token != null) {
      headers.put(TransportMethods.AUTH_TOKEN, token);
    }
    ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", port)
      .usePlaintext()
      .intercept(MetadataUtils.newAttachHeadersInterceptor(headers))
      .build();
    try {
      CountDownLatch done = new CountDownLatch(1);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      ClientCalls.asyncServerStreamingCall(
        channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
        WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
        new StreamObserver<>() {
          @Override
          public void onNext(WireFrame value) {}

          @Override
          public void onError(Throwable t) {
            failure.set(t);
            done.countDown();
          }

          @Override
          public void onCompleted() {
            done.countDown();
          }
        }
      );
      if (!done.await(5, TimeUnit.SECONDS)) {
        return Status.Code.DEADLINE_EXCEEDED;
      }
      return failure.get() == null ? Status.Code.OK : Status.fromThrowable(failure.get()).getCode();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    } finally {
      shutdownChannel(channel);
    }
  }

  private static void sendSyncFromOrders(int port, String connApp, String instanceId, String token, String key) {
    Metadata headers = TransportMethods.handshakeHeaders(connApp, ZetaAppProperties.DEFAULT_GROUP, instanceId);
    headers.put(TransportMethods.AUTH_TOKEN, token);
    ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", port)
      .usePlaintext()
      .intercept(MetadataUtils.newAttachHeadersInterceptor(headers))
      .build();
    try {
      CountDownLatch done = new CountDownLatch(1);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      StreamObserver<WireFrame> uplink = ClientCalls.asyncClientStreamingCall(
        channel.newCall(TransportMethods.UPLINK, CallOptions.DEFAULT),
        new StreamObserver<>() {
          @Override
          public void onNext(TransportMethods.Ack value) {}

          @Override
          public void onError(Throwable t) {
            failure.set(t);
            done.countDown();
          }

          @Override
          public void onCompleted() {
            done.countDown();
          }
        }
      );
      uplink.onNext(
        WireCodec.encodeSync(
          "orders-spoof",
          77L,
          SyncType.INVALIDATE,
          1L,
          TimeSource.currentTimeMillis() + 10_000L,
          key
        )
      );
      uplink.onCompleted();
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(failure.get()).isNull();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    } finally {
      shutdownChannel(channel);
    }
  }

  private static void shutdownChannel(ManagedChannel channel) {
    channel.shutdownNow();
    try {
      channel.awaitTermination(2L, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void awaitNextWallTick() {
    long seedMs = TimeSource.currentTimeMillis();
    Await.until(() -> TimeSource.currentTimeMillis() > seedMs, AWAIT_TIMEOUT);
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> asMap(@Nullable Object value) {
    assertThat(value).isInstanceOf(Map.class);
    return (Map<String, Object>) value;
  }

  private static void write(Path path, String content) {
    try {
      Files.writeString(path, content);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
