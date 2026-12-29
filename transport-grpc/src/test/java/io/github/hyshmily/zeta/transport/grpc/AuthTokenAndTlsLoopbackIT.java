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
package io.github.hyshmily.zeta.transport.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaLoopbackTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcTransport;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/** Real-socket loopback tests for native TLS, mTLS, and rotating {@code auth-tokens}. */
@ZetaLoopbackTest
class AuthTokenAndTlsLoopbackIT {

  private static final TransportTuning TUNING = new TransportTuning(
    1 << 20,
    64,
    1 << 20,
    256 * 1024,
    30_000L,
    10_000L,
    true,
    7_500L,
    0L
  );

  @Test
  void connectsOverTlsAndValidatesSharedAuthToken() throws Exception {
    TransportProperties.Tls serverTls = tls(true, "server-cert.pem", "server-key.pem", "");
    TransportProperties.Tls clientTls = tls(true, "", "", "ca.pem");
    AtomicInteger reports = new AtomicInteger();
    CountDownLatch greeted = new CountDownLatch(1);
    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          List.of("shared-secret"),
          serverTls,
          null
        )
      )
    ) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> reports.incrementAndGet());
      server.onSessionOpened(tenant -> new WireFrame(new byte[] { WireFrame.TAG_HEARTBEAT, 1 }), null);
      server.start();

      try (
        GrpcTransport transport = GrpcTransport.connect(
          "localhost",
          server.port(),
          "order",
          ZetaAppProperties.DEFAULT_GROUP,
          "app-1",
          PrefixSubscription.WILDCARD,
          frame -> greeted.countDown(),
          TUNING,
          null,
          null,
          () -> "shared-secret",
          clientTls
        )
      ) {
        Await.until(transport::isReady);
        assertThat(greeted.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(transport.send(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }))).isTrue();
        Await.until(() -> reports.get() == 1);
      }
    }
  }

  @Test
  void reconnectReadsUpdatedTokenFromSupplier() throws Exception {
    AtomicReference<String> token = new AtomicReference<>("token-a");
    AtomicInteger reports = new AtomicInteger();
    CountDownLatch greeted = new CountDownLatch(1);
    Logger serverLogger = (Logger) LoggerFactory.getLogger(GrpcWorkerServer.class);
    Logger clientLogger = (Logger) LoggerFactory.getLogger(GrpcTransport.class);
    CapturingAppender clientAppender = new CapturingAppender();
    CapturingAppender appender = new CapturingAppender();
    boolean previousClientAdditive = clientLogger.isAdditive();
    boolean previousAdditive = serverLogger.isAdditive();
    clientAppender.start();
    appender.start();
    clientLogger.addAppender(clientAppender);
    serverLogger.addAppender(appender);
    clientLogger.setAdditive(false);
    serverLogger.setAdditive(false);
    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          List.of("token-b"),
          null,
          null
        )
      )
    ) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> reports.incrementAndGet());
      server.onSessionOpened(tenant -> new WireFrame(new byte[] { WireFrame.TAG_HEARTBEAT, 1 }), null);
      server.start();

      try (
        GrpcTransport transport = GrpcTransport.connect(
          "localhost",
          server.port(),
          "order",
          ZetaAppProperties.DEFAULT_GROUP,
          "app-1",
          PrefixSubscription.WILDCARD,
          frame -> greeted.countDown(),
          TUNING,
          null,
          null,
          token::get,
          null
        )
      ) {
        Await.until(() -> appender.warnings.size() >= 2 && clientAppender.warnings.size() >= 2);
        assertThat(appender.warnings).allMatch(msg -> msg.contains("invalid or missing auth token"));
        assertThat(clientAppender.warnings).allMatch(msg -> msg.contains("UNAUTHENTICATED"));
        assertThat(greeted.getCount()).isEqualTo(1);
        token.set("token-b");
        assertThat(greeted.await(5, TimeUnit.SECONDS)).isTrue();
        Await.until(transport::isReady);
        assertThat(transport.send(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }))).isTrue();
        Await.until(() -> reports.get() == 1);
      }
    } finally {
      clientLogger.setAdditive(previousClientAdditive);
      clientLogger.detachAppender(clientAppender);
      clientAppender.stop();
      serverLogger.setAdditive(previousAdditive);
      serverLogger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void mutualTlsConnectsWithClientCertAndRejectsWorkerMissingKeyPair() throws Exception {
    TransportProperties.Tls incomplete = tls(true, "", "", "ca.pem");
    assertThatThrownBy(() ->
      new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          List.of(),
          incomplete,
          null
        )
      )
    )
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("cert-chain");

    TransportProperties.Tls serverMtls = tls(true, "server-cert.pem", "server-key.pem", "ca.pem");
    TransportProperties.Tls clientMtls = tls(true, "client-cert.pem", "client-key.pem", "ca.pem");
    CountDownLatch greeted = new CountDownLatch(1);
    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          List.of(),
          serverMtls,
          null
        )
      )
    ) {
      server.onSessionOpened(tenant -> new WireFrame(new byte[] { WireFrame.TAG_HEARTBEAT, 1 }), null);
      server.start();

      try (
        GrpcTransport transport = GrpcTransport.connect(
          "localhost",
          server.port(),
          "order",
          ZetaAppProperties.DEFAULT_GROUP,
          "app-1",
          PrefixSubscription.WILDCARD,
          frame -> greeted.countDown(),
          TUNING,
          null,
          null,
          () -> null,
          clientMtls
        )
      ) {
        Await.until(transport::isConnected);
        assertThat(greeted.await(5, TimeUnit.SECONDS)).isTrue();
      }
    }
  }

  @Test
  void multiTenantMtlsRejectsSpoofedTenantIdentityAndAllowsAfterLiveAllowlistUpdate() throws Exception {
    TransportProperties.Tls oneWayTls = tls(true, "server-cert.pem", "server-key.pem", "");
    Map<String, GrpcWorkerServer.TenantAccess> singlePolicy = Map.of(
      "alpha",
      new GrpcWorkerServer.TenantAccess(List.of(), List.of("cn:zeta-test-app"))
    );
    assertThatThrownBy(() ->
      new GrpcWorkerServer(
        new GrpcWorkerServer.Config(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          oneWayTls,
          null,
          singlePolicy,
          null,
          null,
          null,
          null
        )
      )
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("requires mTLS");

    TransportProperties.Tls serverMtls = tls(true, "server-cert.pem", "server-key.pem", "ca.pem");
    TransportProperties.Tls clientMtls = tls(true, "client-cert.pem", "client-key.pem", "ca.pem");
    Map<String, GrpcWorkerServer.TenantAccess> tenants = Map.of(
      "alpha",
      new GrpcWorkerServer.TenantAccess(List.of(), List.of("cn:zeta-test-app")),
      "beta",
      new GrpcWorkerServer.TenantAccess(List.of(), List.of("cn:other-app"))
    );
    Logger serverLogger = (Logger) LoggerFactory.getLogger(GrpcWorkerServer.class);
    Logger clientLogger = (Logger) LoggerFactory.getLogger(GrpcTransport.class);
    CapturingAppender serverAppender = new CapturingAppender();
    CapturingAppender clientAppender = new CapturingAppender();
    boolean prevServerAdditive = serverLogger.isAdditive();
    boolean prevClientAdditive = clientLogger.isAdditive();
    serverAppender.start();
    clientAppender.start();
    serverLogger.addAppender(serverAppender);
    clientLogger.addAppender(clientAppender);
    serverLogger.setAdditive(false);
    clientLogger.setAdditive(false);
    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        new GrpcWorkerServer.Config(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          serverMtls,
          null,
          tenants,
          null,
          null,
          null,
          null
        )
      )
    ) {
      AtomicInteger alphaReports = new AtomicInteger();
      AtomicInteger betaReports = new AtomicInteger();
      CountDownLatch alphaGreeted = new CountDownLatch(1);
      CountDownLatch betaGreeted = new CountDownLatch(1);
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> {
        if ("alpha".equals(tenant)) {
          alphaReports.incrementAndGet();
        } else {
          betaReports.incrementAndGet();
        }
      });
      server.onSessionOpened(tenant -> new WireFrame(new byte[] { WireFrame.TAG_HEARTBEAT, 1 }), null);
      server.start();
      assertThat(server.requiresClientAuth()).isTrue();

      try (
        GrpcTransport alpha = GrpcTransport.connect(
          "localhost",
          server.port(),
          "alpha",
          ZetaAppProperties.DEFAULT_GROUP,
          "alpha-1",
          PrefixSubscription.WILDCARD,
          frame -> alphaGreeted.countDown(),
          TUNING,
          null,
          null,
          () -> null,
          clientMtls
        );
        GrpcTransport beta = GrpcTransport.connect(
          "localhost",
          server.port(),
          "beta",
          ZetaAppProperties.DEFAULT_GROUP,
          "beta-1",
          PrefixSubscription.WILDCARD,
          frame -> betaGreeted.countDown(),
          TUNING,
          null,
          null,
          () -> null,
          clientMtls
        )
      ) {
        assertThat(alphaGreeted.await(5, TimeUnit.SECONDS)).isTrue();
        Await.until(alpha::isReady);
        assertThat(alpha.send(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }))).isTrue();
        Await.until(() -> alphaReports.get() == 1);

        Await.until(() -> !serverAppender.warnings.isEmpty() && !clientAppender.warnings.isEmpty());
        assertThat(serverAppender.warnings).allMatch(msg ->
          msg.contains("client certificate identity is not authorized for tenant 'beta'")
        );
        assertThat(clientAppender.warnings).allMatch(msg -> msg.contains("PERMISSION_DENIED"));
        assertThat(betaGreeted.getCount()).isEqualTo(1);

        server.updateAllowedClientIdentities("beta", List.of("cn:zeta-test-app"));
        assertThat(betaGreeted.await(5, TimeUnit.SECONDS)).isTrue();
        Await.until(beta::isReady);
        assertThat(beta.send(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 2 }))).isTrue();
        Await.until(() -> betaReports.get() == 1);
      }
    } finally {
      clientLogger.setAdditive(prevClientAdditive);
      clientLogger.detachAppender(clientAppender);
      clientAppender.stop();
      serverLogger.setAdditive(prevServerAdditive);
      serverLogger.detachAppender(serverAppender);
      serverAppender.stop();
    }
  }

  private static TransportProperties.Tls tls(boolean enabled, String cert, String key, String trust) {
    TransportProperties.Tls tls = new TransportProperties.Tls();
    tls.setEnabled(enabled);
    tls.setCertChain(cert.isEmpty() ? "" : resourcePath(cert));
    tls.setPrivateKey(key.isEmpty() ? "" : resourcePath(key));
    tls.setTrustCert(trust.isEmpty() ? "" : resourcePath(trust));
    return tls;
  }

  private static String resourcePath(String name) {
    try {
      return Path.of(AuthTokenAndTlsLoopbackIT.class.getResource("/tls/" + name).toURI()).toString();
    } catch (Exception e) {
      throw new IllegalStateException("Missing TLS test fixture: " + name, e);
    }
  }

  private static final class CapturingAppender extends AppenderBase<ILoggingEvent> {

    private final List<String> warnings = new CopyOnWriteArrayList<>();

    @Override
    protected void append(ILoggingEvent event) {
      if (event.getLevel().isGreaterOrEqual(Level.WARN)) {
        warnings.add(event.getFormattedMessage());
      }
    }
  }
}
