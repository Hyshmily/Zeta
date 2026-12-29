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
import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ssl.DefaultSslBundleRegistry;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.pem.PemSslStoreBundle;
import org.springframework.boot.ssl.pem.PemSslStoreDetails;

/** Real-socket loopback tests verifying zero-downtime leaf, mTLS CA, and SSL bundle TLS rotation. */
@ZetaLoopbackTest
class TlsHotRotationLoopbackIT {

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

  @TempDir
  Path dir;

  @Test
  void rotatesServerLeafCertViaAtomicPemSwapWithoutDroppingLiveStream() throws Exception {
    Path cert = dir.resolve("server-cert.pem");
    Path key = dir.resolve("server-key.pem");
    Path ca = dir.resolve("ca.pem");
    atomicCopy("rot-server-a1-cert.pem", cert);
    atomicCopy("rot-server-a1-key.pem", key);
    atomicCopy("rot-ca-a.pem", ca);

    BigInteger serialA1 = readSerial(resourcePath("rot-server-a1-cert.pem"));
    BigInteger serialA2 = readSerial(resourcePath("rot-server-a2-cert.pem"));

    TransportProperties.Tls serverTls = fileTls(cert, key, null);
    TransportProperties.Tls clientTls = fileTls(null, null, ca);
    AtomicInteger received = new AtomicInteger();
    CountDownLatch greeted = new CountDownLatch(1);
    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          List.of(),
          serverTls,
          null
        )
      )
    ) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> received.incrementAndGet());
      server.onSessionOpened(tenant -> new WireFrame(new byte[] { WireFrame.TAG_HEARTBEAT, 1 }), null);
      server.start();

      try (
        GrpcTransport liveClient = GrpcTransport.connect(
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
          clientTls
        )
      ) {
        Await.until(liveClient::isReady);
        assertThat(greeted.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(probeServerSerial(server.port())).isEqualTo(serialA1);

        atomicCopy("rot-server-a2-cert.pem", cert);
        atomicCopy("rot-server-a2-key.pem", key);
        Await.until(() -> serialA2.equals(probeServerSerial(server.port())), Duration.ofSeconds(10));

        assertThat(liveClient.isReady()).isTrue();
        assertThat(liveClient.send(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }))).isTrue();
        Await.until(() -> received.get() == 1);
      }
    }
  }

  @Test
  void rotatesMtlsCaRootViaAtomicPemSwapAndRejectsOldClientCert() throws Exception {
    Path serverCert = dir.resolve("server-cert.pem");
    Path serverKey = dir.resolve("server-key.pem");
    Path serverCa = dir.resolve("server-ca.pem");
    atomicCopy("rot-server-a1-cert.pem", serverCert);
    atomicCopy("rot-server-a1-key.pem", serverKey);
    atomicCopy("rot-ca-a.pem", serverCa);

    TransportProperties.Tls serverTls = fileTls(serverCert, serverKey, serverCa);
    TransportProperties.Tls clientA = resourceTls("rot-client-a-cert.pem", "rot-client-a-key.pem", "rot-ca-a.pem");
    TransportProperties.Tls clientB = resourceTls("rot-client-b-cert.pem", "rot-client-b-key.pem", "rot-ca-b.pem");
    TransportProperties.Tls staleClient = resourceTls("rot-client-a-cert.pem", "rot-client-a-key.pem", "rot-ca-b.pem");

    AtomicInteger received = new AtomicInteger();
    CountDownLatch greetedA = new CountDownLatch(1);
    CountDownLatch greetedB = new CountDownLatch(1);
    CountDownLatch greetedStale = new CountDownLatch(1);

    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          List.of(),
          serverTls,
          null
        )
      )
    ) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> received.incrementAndGet());
      server.onSessionOpened(tenant -> new WireFrame(new byte[] { WireFrame.TAG_HEARTBEAT, 1 }), null);
      server.start();

      try (
        GrpcTransport liveClientA = GrpcTransport.connect(
          "localhost",
          server.port(),
          "order",
          ZetaAppProperties.DEFAULT_GROUP,
          "app-a",
          PrefixSubscription.WILDCARD,
          frame -> greetedA.countDown(),
          TUNING,
          null,
          null,
          () -> null,
          clientA
        )
      ) {
        Await.until(liveClientA::isReady);
        assertThat(greetedA.await(5, TimeUnit.SECONDS)).isTrue();

        atomicCopy("rot-server-b-cert.pem", serverCert);
        atomicCopy("rot-server-b-key.pem", serverKey);
        atomicCopy("rot-ca-b.pem", serverCa);

        // New mTLS client signed by CA B connects once the watcher swaps server cert and CA root.
        try (
          GrpcTransport newClientB = GrpcTransport.connect(
            "localhost",
            server.port(),
            "order",
            ZetaAppProperties.DEFAULT_GROUP,
            "app-b",
            PrefixSubscription.WILDCARD,
            frame -> greetedB.countDown(),
            TUNING,
            null,
            null,
            () -> null,
            clientB
          )
        ) {
          assertThat(greetedB.await(10, TimeUnit.SECONDS)).isTrue();
          Await.until(newClientB::isReady);
        }

        // Existing stream established under CA A stays healthy.
        assertThat(liveClientA.isReady()).isTrue();
        assertThat(liveClientA.send(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }))).isTrue();
        Await.until(() -> received.get() == 1);

        // New mTLS client presenting revoked CA A cert fails handshake.
        try (
          GrpcTransport rejectedA = GrpcTransport.connect(
            "localhost",
            server.port(),
            "order",
            ZetaAppProperties.DEFAULT_GROUP,
            "app-stale",
            PrefixSubscription.WILDCARD,
            frame -> greetedStale.countDown(),
            TUNING,
            null,
            null,
            () -> null,
            staleClient
          )
        ) {
          assertThat(greetedStale.await(1, TimeUnit.SECONDS)).isFalse();
          assertThat(rejectedA.isConnected()).isFalse();
        }
      }
    }
  }

  @Test
  void rotatesMtlsCredentialsViaSpringSslBundlesCallback() throws Exception {
    DefaultSslBundleRegistry registry = new DefaultSslBundleRegistry();
    registry.registerBundle(
      "zeta-server",
      pemBundle("rot-server-a1-cert.pem", "rot-server-a1-key.pem", "rot-ca-a.pem")
    );
    TransportProperties.Tls serverTls = new TransportProperties.Tls();
    serverTls.setEnabled(true);
    serverTls.setBundle("zeta-server");

    TransportProperties.Tls clientA = resourceTls("rot-client-a-cert.pem", "rot-client-a-key.pem", "rot-ca-a.pem");
    TransportProperties.Tls clientB = resourceTls("rot-client-b-cert.pem", "rot-client-b-key.pem", "rot-ca-b.pem");
    TransportProperties.Tls staleClient = resourceTls("rot-client-a-cert.pem", "rot-client-a-key.pem", "rot-ca-b.pem");

    AtomicInteger received = new AtomicInteger();
    CountDownLatch greetedA = new CountDownLatch(1);
    CountDownLatch greetedB = new CountDownLatch(1);
    CountDownLatch greetedStale = new CountDownLatch(1);

    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          List.of(),
          serverTls,
          registry
        )
      )
    ) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> received.incrementAndGet());
      server.onSessionOpened(tenant -> new WireFrame(new byte[] { WireFrame.TAG_HEARTBEAT, 1 }), null);
      server.start();

      try (
        GrpcTransport liveClientA = GrpcTransport.connect(
          "localhost",
          server.port(),
          "order",
          ZetaAppProperties.DEFAULT_GROUP,
          "app-a",
          PrefixSubscription.WILDCARD,
          frame -> greetedA.countDown(),
          TUNING,
          null,
          null,
          () -> null,
          clientA
        )
      ) {
        Await.until(liveClientA::isReady);
        assertThat(greetedA.await(5, TimeUnit.SECONDS)).isTrue();

        registry.updateBundle(
          "zeta-server",
          pemBundle("rot-server-b-cert.pem", "rot-server-b-key.pem", "rot-ca-b.pem")
        );

        assertThat(liveClientA.isReady()).isTrue();
        assertThat(liveClientA.send(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }))).isTrue();
        Await.until(() -> received.get() == 1);

        try (
          GrpcTransport newClientB = GrpcTransport.connect(
            "localhost",
            server.port(),
            "order",
            ZetaAppProperties.DEFAULT_GROUP,
            "app-b",
            PrefixSubscription.WILDCARD,
            frame -> greetedB.countDown(),
            TUNING,
            null,
            null,
            () -> null,
            clientB
          )
        ) {
          Await.until(newClientB::isReady);
          assertThat(greetedB.await(5, TimeUnit.SECONDS)).isTrue();
        }

        try (
          GrpcTransport rejectedA = GrpcTransport.connect(
            "localhost",
            server.port(),
            "order",
            ZetaAppProperties.DEFAULT_GROUP,
            "app-stale",
            PrefixSubscription.WILDCARD,
            frame -> greetedStale.countDown(),
            TUNING,
            null,
            null,
            () -> null,
            staleClient
          )
        ) {
          assertThat(greetedStale.await(1, TimeUnit.SECONDS)).isFalse();
          assertThat(rejectedA.isConnected()).isFalse();
        }
      }
    }
  }

  @Test
  void corruptPemReloadRetainsLastValidCertificate() throws Exception {
    Path cert = dir.resolve("server-cert.pem");
    Path key = dir.resolve("server-key.pem");
    Path ca = dir.resolve("ca.pem");
    atomicCopy("rot-server-a1-cert.pem", cert);
    atomicCopy("rot-server-a1-key.pem", key);
    atomicCopy("rot-ca-a.pem", ca);

    BigInteger serialA1 = readSerial(resourcePath("rot-server-a1-cert.pem"));
    TransportProperties.Tls serverTls = fileTls(cert, key, null);
    TransportProperties.Tls clientTls = fileTls(null, null, ca);

    Logger tlsLogger = (Logger) LoggerFactory.getLogger(ReloadableTls.class);
    CapturingAppender appender = new CapturingAppender();
    boolean previousAdditive = tlsLogger.isAdditive();
    appender.start();
    tlsLogger.addAppender(appender);
    tlsLogger.setAdditive(false);
    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          List.of(),
          serverTls,
          null
        )
      )
    ) {
      server.onSessionOpened(tenant -> new WireFrame(new byte[] { WireFrame.TAG_HEARTBEAT, 1 }), null);
      server.start();

      // Overwrite cert with garbage and wait for ReloadableTls to reject it while keeping A1.
      Path tmp = dir.resolve("server-cert.pem.tmp");
      Files.writeString(tmp, "not-a-valid-pem-certificate", StandardCharsets.UTF_8);
      Files.move(tmp, cert, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

      Await.until(() -> !appender.warnings.isEmpty(), Duration.ofSeconds(10));
      assertThat(appender.warnings.get(0)).contains("retaining previous credentials");
      assertThat(probeServerSerial(server.port())).isEqualTo(serialA1);

      CountDownLatch greeted = new CountDownLatch(1);
      try (
        GrpcTransport client = GrpcTransport.connect(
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
          clientTls
        )
      ) {
        Await.until(client::isReady);
        assertThat(greeted.await(5, TimeUnit.SECONDS)).isTrue();
      }
    } finally {
      tlsLogger.setAdditive(previousAdditive);
      tlsLogger.detachAppender(appender);
      appender.stop();
    }
  }

  private void atomicCopy(String resourceName, Path target) throws IOException {
    Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
    Files.copy(resourcePath(resourceName), tmp, StandardCopyOption.REPLACE_EXISTING);
    Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
  }

  private static TransportProperties.Tls fileTls(Path cert, Path key, Path trust) {
    TransportProperties.Tls tls = new TransportProperties.Tls();
    tls.setEnabled(true);
    tls.setCertChain(cert == null ? "" : cert.toString());
    tls.setPrivateKey(key == null ? "" : key.toString());
    tls.setTrustCert(trust == null ? "" : trust.toString());
    return tls;
  }

  private static TransportProperties.Tls resourceTls(String cert, String key, String trust) {
    return fileTls(resourcePath(cert), resourcePath(key), resourcePath(trust));
  }

  private static SslBundle pemBundle(String cert, String key, String trust) throws IOException {
    PemSslStoreDetails keyDetails = PemSslStoreDetails.forCertificate(
      Files.readString(resourcePath(cert), StandardCharsets.UTF_8)
    ).withPrivateKey(Files.readString(resourcePath(key), StandardCharsets.UTF_8));
    PemSslStoreDetails trustDetails = PemSslStoreDetails.forCertificates(
      Files.readString(resourcePath(trust), StandardCharsets.UTF_8)
    );
    return SslBundle.of(new PemSslStoreBundle(keyDetails, trustDetails));
  }

  private static BigInteger readSerial(Path certPath) throws Exception {
    try (var in = Files.newInputStream(certPath)) {
      X509Certificate cert = (X509Certificate) java.security.cert.CertificateFactory.getInstance(
        "X.509"
      ).generateCertificate(in);
      return cert.getSerialNumber();
    }
  }

  private static BigInteger probeServerSerial(int port) {
    try {
      SSLContext ssl = SSLContext.getInstance("TLS");
      ssl.init(
        null,
        new TrustManager[] {
          new X509TrustManager() {
            @Override
            public void checkClientTrusted(X509Certificate[] chain, String authType) {}

            @Override
            public void checkServerTrusted(X509Certificate[] chain, String authType) {}

            @Override
            public X509Certificate[] getAcceptedIssuers() {
              return new X509Certificate[0];
            }
          },
        },
        null
      );
      try (SSLSocket socket = (SSLSocket) ssl.getSocketFactory().createSocket("127.0.0.1", port)) {
        socket.setSoTimeout(2_000);
        socket.startHandshake();
        Certificate[] peer = socket.getSession().getPeerCertificates();
        return ((X509Certificate) peer[0]).getSerialNumber();
      }
    } catch (Exception e) {
      throw new IllegalStateException("Failed to inspect server certificate serial", e);
    }
  }

  private static Path resourcePath(String name) {
    try {
      return Path.of(TlsHotRotationLoopbackIT.class.getResource("/tls/" + name).toURI());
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
