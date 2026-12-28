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
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.grpc.netty.shaded.io.netty.buffer.ByteBufAllocator;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ssl.DefaultSslBundleRegistry;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.pem.PemSslStoreBundle;
import org.springframework.boot.ssl.pem.PemSslStoreDetails;

/** Unit tests for {@link ReloadableTls} validation, in-memory SSLEngine handshakes, and credential rotation. */
@ZetaUnitTest
class ReloadableTlsTest {

  @TempDir
  Path dir;

  @Test
  void rejectsInvalidCredentialCombinations() throws Exception {
    DefaultSslBundleRegistry registry = new DefaultSslBundleRegistry();
    registry.registerBundle("trust-only", pemBundle(null, null, "rot-ca-a.pem"));

    TransportProperties.Tls bundleAndPem = new TransportProperties.Tls();
    bundleAndPem.setEnabled(true);
    bundleAndPem.setBundle("trust-only");
    bundleAndPem.setCertChain("cert.pem");
    assertThatThrownBy(() -> ReloadableTls.forServer(bundleAndPem, registry))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("cannot be combined");

    TransportProperties.Tls certOnly = new TransportProperties.Tls();
    certOnly.setEnabled(true);
    certOnly.setCertChain("cert.pem");
    assertThatThrownBy(() -> ReloadableTls.forClient(certOnly, null))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("must both be set");

    TransportProperties.Tls keyOnly = new TransportProperties.Tls();
    keyOnly.setEnabled(true);
    keyOnly.setPrivateKey("key.pem");
    assertThatThrownBy(() -> ReloadableTls.forClient(keyOnly, null))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("must both be set");

    TransportProperties.Tls bundleWithoutRegistry = new TransportProperties.Tls();
    bundleWithoutRegistry.setEnabled(true);
    bundleWithoutRegistry.setBundle("trust-only");
    assertThatThrownBy(() -> ReloadableTls.forClient(bundleWithoutRegistry, null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("SslBundles");

    TransportProperties.Tls serverNoKey = new TransportProperties.Tls();
    serverNoKey.setEnabled(true);
    assertThatThrownBy(() -> ReloadableTls.forServer(serverNoKey, null))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("cert-chain and zeta.transport.tls.private-key");

    TransportProperties.Tls serverTrustOnly = new TransportProperties.Tls();
    serverTrustOnly.setEnabled(true);
    serverTrustOnly.setBundle("trust-only");
    assertThatThrownBy(() -> ReloadableTls.forServer(serverTrustOnly, registry))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("certificate chain and private key");

    TransportProperties.Tls missingPem = fileTls(dir.resolve("missing-cert.pem"), dir.resolve("missing-key.pem"), null);
    assertThatThrownBy(() -> ReloadableTls.forServer(missingPem, null)).isInstanceOf(UncheckedIOException.class);
  }

  @Test
  void clientWithoutFilesOrWithReloadDisabledStartsAndClosesIdempotently() throws Exception {
    TransportProperties.Tls bareClient = new TransportProperties.Tls();
    bareClient.setEnabled(true);
    try (ReloadableTls client = ReloadableTls.forClient(bareClient, null)) {
      assertThat(client.sslContext()).isNotNull();
      client.start();
      client.start();
      client.close();
      client.close();
      client.start();
    }

    TransportProperties.Tls noReload = resourceTls("rot-server-a1-cert.pem", "rot-server-a1-key.pem", null);
    noReload.setReload(false);
    try (ReloadableTls server = ReloadableTls.forServer(noReload, null)) {
      assertThat(server.sslContext()).isNotNull();
      assertThat(server.requiresClientAuth()).isFalse();
      server.start();
    }

    TransportProperties.Tls clientWithTrust = resourceTls(null, null, "rot-ca-a.pem");
    try (ReloadableTls client = ReloadableTls.forClient(clientWithTrust, null)) {
      assertThat(client.requiresClientAuth()).isFalse();
    }
  }

  @Test
  void bundleCallbackRotatesMtlsAndIgnoresIncompleteOrPostCloseUpdates() throws Exception {
    DefaultSslBundleRegistry registry = new DefaultSslBundleRegistry();
    registry.registerBundle(
      "zeta-server",
      pemBundle("rot-server-a1-cert.pem", "rot-server-a1-key.pem", "rot-ca-a.pem")
    );

    TransportProperties.Tls serverTls = new TransportProperties.Tls();
    serverTls.setEnabled(true);
    serverTls.setBundle("zeta-server");

    TransportProperties.Tls clientATls = resourceTls("rot-client-a-cert.pem", "rot-client-a-key.pem", "rot-ca-a.pem");
    TransportProperties.Tls clientBTls = resourceTls("rot-client-b-cert.pem", "rot-client-b-key.pem", "rot-ca-b.pem");
    BigInteger serialA1 = readSerial(resourcePath("rot-server-a1-cert.pem"));
    BigInteger serialB = readSerial(resourcePath("rot-server-b-cert.pem"));

    try (
      ReloadableTls server = ReloadableTls.forServer(serverTls, registry);
      ReloadableTls clientA = ReloadableTls.forClient(clientATls, null);
      ReloadableTls clientB = ReloadableTls.forClient(clientBTls, null)
    ) {
      server.start();
      assertThat(handshakeServerSerial(server, clientA)).isEqualTo(serialA1);

      // Omitting key or trust material retains the previous delegates.
      registry.updateBundle("zeta-server", pemBundle(null, null, "rot-ca-b.pem"));
      assertThat(handshakeServerSerial(server, clientA)).isEqualTo(serialA1);
      registry.updateBundle("zeta-server", pemBundle("rot-server-b-cert.pem", "rot-server-b-key.pem", null));
      assertThat(handshakeServerSerial(server, clientA)).isEqualTo(serialA1);

      // Complete update swaps both key and trust managers atomically for new handshakes.
      registry.updateBundle("zeta-server", pemBundle("rot-server-b-cert.pem", "rot-server-b-key.pem", "rot-ca-b.pem"));
      assertThat(handshakeServerSerial(server, clientB)).isEqualTo(serialB);
      assertThatThrownBy(() -> handshakeServerSerial(server, clientA)).isInstanceOf(SSLException.class);

      server.close();
      // Post-close bundle update is ignored without throwing.
      registry.updateBundle(
        "zeta-server",
        pemBundle("rot-server-a1-cert.pem", "rot-server-a1-key.pem", "rot-ca-a.pem")
      );
    }
  }

  @Test
  void bundleUpdateWithCorruptManagerMaterialRetainsPreviousCredentials() throws Exception {
    DefaultSslBundleRegistry registry = new DefaultSslBundleRegistry();
    registry.registerBundle(
      "zeta-server",
      pemBundle("rot-server-a1-cert.pem", "rot-server-a1-key.pem", "rot-ca-a.pem")
    );
    TransportProperties.Tls serverTls = new TransportProperties.Tls();
    serverTls.setEnabled(true);
    serverTls.setBundle("zeta-server");
    TransportProperties.Tls clientATls = resourceTls("rot-client-a-cert.pem", "rot-client-a-key.pem", "rot-ca-a.pem");
    BigInteger serialA1 = readSerial(resourcePath("rot-server-a1-cert.pem"));

    Logger tlsLogger = (Logger) LoggerFactory.getLogger(ReloadableTls.class);
    CapturingAppender appender = new CapturingAppender();
    boolean previousAdditive = tlsLogger.isAdditive();
    appender.start();
    tlsLogger.addAppender(appender);
    tlsLogger.setAdditive(false);
    try (
      ReloadableTls server = ReloadableTls.forServer(serverTls, registry);
      ReloadableTls clientA = ReloadableTls.forClient(clientATls, null)
    ) {
      server.start();
      assertThat(handshakeServerSerial(server, clientA)).isEqualTo(serialA1);

      SslBundle broken = SslBundle.of(
        new PemSslStoreBundle(
          PemSslStoreDetails.forCertificate("not-pem").withPrivateKey("not-key"),
          PemSslStoreDetails.forCertificates("not-ca")
        )
      );
      registry.updateBundle("zeta-server", broken);
      assertThat(appender.warnings).isNotEmpty();
      assertThat(appender.warnings.get(0)).contains("retaining previous credentials");
      assertThat(handshakeServerSerial(server, clientA)).isEqualTo(serialA1);
    } finally {
      tlsLogger.setAdditive(previousAdditive);
      tlsLogger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void pemWatcherRotatesServerLeafAndRetainsPreviousOnCorruptFile() throws Exception {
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

    Logger tlsLogger = (Logger) LoggerFactory.getLogger(ReloadableTls.class);
    CapturingAppender appender = new CapturingAppender();
    boolean previousAdditive = tlsLogger.isAdditive();
    appender.start();
    tlsLogger.addAppender(appender);
    tlsLogger.setAdditive(false);
    try (
      ReloadableTls server = ReloadableTls.forServer(serverTls, null);
      ReloadableTls client = ReloadableTls.forClient(clientTls, null)
    ) {
      server.start();
      assertThat(handshakeServerSerial(server, client)).isEqualTo(serialA1);

      Path tmp = dir.resolve("server-cert.pem.tmp");
      Files.writeString(tmp, "not-a-valid-pem", StandardCharsets.UTF_8);
      Files.move(tmp, cert, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
      Await.until(() -> !appender.warnings.isEmpty(), Duration.ofSeconds(10));
      assertThat(appender.warnings.get(0)).contains("retaining previous credentials");
      assertThat(handshakeServerSerial(server, client)).isEqualTo(serialA1);

      atomicCopy("rot-server-a2-cert.pem", cert);
      atomicCopy("rot-server-a2-key.pem", key);
      Await.until(() -> serialA2.equals(tryHandshakeServerSerial(server, client)), Duration.ofSeconds(10));
    } finally {
      tlsLogger.setAdditive(previousAdditive);
      tlsLogger.detachAppender(appender);
      appender.stop();
    }
  }

  private static BigInteger tryHandshakeServerSerial(ReloadableTls server, ReloadableTls client) {
    try {
      return handshakeServerSerial(server, client);
    } catch (SSLException e) {
      return BigInteger.ZERO;
    }
  }

  private static BigInteger handshakeServerSerial(ReloadableTls server, ReloadableTls client) throws SSLException {
    SSLEngine serverEngine = server.sslContext().newEngine(ByteBufAllocator.DEFAULT);
    SSLEngine clientEngine = client.sslContext().newEngine(ByteBufAllocator.DEFAULT, "localhost", 443);
    serverEngine.setUseClientMode(false);
    clientEngine.setUseClientMode(true);
    ByteBuffer empty = ByteBuffer.allocate(0);
    ByteBuffer cToS = ByteBuffer.allocate(clientEngine.getSession().getPacketBufferSize() * 2);
    ByteBuffer sToC = ByteBuffer.allocate(serverEngine.getSession().getPacketBufferSize() * 2);
    ByteBuffer cApp = ByteBuffer.allocate(clientEngine.getSession().getApplicationBufferSize() * 2);
    ByteBuffer sApp = ByteBuffer.allocate(serverEngine.getSession().getApplicationBufferSize() * 2);
    try {
      clientEngine.beginHandshake();
      serverEngine.beginHandshake();
      for (int i = 0; i < 64; i++) {
        boolean clientDone = isDone(clientEngine.getHandshakeStatus());
        boolean serverDone = isDone(serverEngine.getHandshakeStatus());
        if (clientDone && serverDone) {
          return ((X509Certificate) clientEngine.getSession().getPeerCertificates()[0]).getSerialNumber();
        }
        step(clientEngine, empty, cToS, sToC, cApp);
        step(serverEngine, empty, sToC, cToS, sApp);
      }
      throw new IllegalStateException("In-memory TLS handshake did not finish");
    } finally {
      clientEngine.closeOutbound();
      serverEngine.closeOutbound();
    }
  }

  private static void step(
    SSLEngine engine,
    ByteBuffer empty,
    ByteBuffer outNet,
    ByteBuffer inNet,
    ByteBuffer inApp
  ) throws SSLException {
    SSLEngineResult.HandshakeStatus status = engine.getHandshakeStatus();
    if (status == SSLEngineResult.HandshakeStatus.NEED_TASK) {
      Runnable task;
      while ((task = engine.getDelegatedTask()) != null) {
        task.run();
      }
    } else if (status == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
      engine.wrap(empty, outNet);
    } else if (status == SSLEngineResult.HandshakeStatus.NEED_UNWRAP) {
      inNet.flip();
      try {
        if (inNet.hasRemaining()) {
          inApp.clear();
          engine.unwrap(inNet, inApp);
        }
      } finally {
        inNet.compact();
      }
    }
  }

  private static boolean isDone(SSLEngineResult.HandshakeStatus status) {
    return (
      status == SSLEngineResult.HandshakeStatus.FINISHED || status == SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING
    );
  }

  private static void atomicCopy(String resourceName, Path target) throws IOException {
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
    return fileTls(
      cert == null ? null : resourcePath(cert),
      key == null ? null : resourcePath(key),
      trust == null ? null : resourcePath(trust)
    );
  }

  private static SslBundle pemBundle(String cert, String key, String trust) throws IOException {
    PemSslStoreDetails keyDetails = null;
    if (cert != null && key != null) {
      keyDetails = PemSslStoreDetails.forCertificate(
        Files.readString(resourcePath(cert), StandardCharsets.UTF_8)
      ).withPrivateKey(Files.readString(resourcePath(key), StandardCharsets.UTF_8));
    }
    PemSslStoreDetails trustDetails =
      trust == null
        ? null
        : PemSslStoreDetails.forCertificates(Files.readString(resourcePath(trust), StandardCharsets.UTF_8));
    return SslBundle.of(new PemSslStoreBundle(keyDetails, trustDetails));
  }

  private static BigInteger readSerial(Path certPath) throws Exception {
    try (var in = Files.newInputStream(certPath)) {
      return ((X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in)).getSerialNumber();
    }
  }

  private static Path resourcePath(String name) {
    try {
      return Path.of(ReloadableTlsTest.class.getResource("/tls/" + name).toURI());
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
