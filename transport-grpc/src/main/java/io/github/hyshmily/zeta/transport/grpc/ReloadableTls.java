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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.util.FileWatcher;
import io.github.hyshmily.zeta.util.Internal;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslProvider;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509ExtendedKeyManager;
import javax.net.ssl.X509ExtendedTrustManager;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.boot.ssl.pem.PemSslStoreBundle;
import org.springframework.boot.ssl.pem.PemSslStoreDetails;

/**
 * Holds a single Netty JDK {@link SslContext} backed by delegating key and trust managers so leaf
 * certificates and CA roots rotate atomically for new handshakes without restarting listeners or
 * disrupting established HTTP/2 streams.
 *
 * <p>Credential sources are either a Spring Boot {@link SslBundles} entry or direct PEM files.
 * Failed reloads log a warning and retain the last valid managers. Uses {@link SslProvider#JDK} so
 * both key selection and client CA lists consult the live delegates on every new handshake.
 */
@Internal
@Slf4j
public final class ReloadableTls implements AutoCloseable {

  private final String role;
  private final boolean server;
  private final boolean reload;
  private final SslContext sslContext;
  private final @Nullable Path keyPath;
  private final @Nullable Path certPath;
  private final List<Path> watchedFiles;
  private final @Nullable Path trustPath;
  private final @Nullable String bundleName;
  private final @Nullable SslBundles sslBundles;
  private final @Nullable DelegatingKeyManager keyManager;
  private final @Nullable DelegatingTrustManager trustManager;

  private final ReentrantLock lock = new ReentrantLock();

  private volatile boolean closed;

  @GuardedBy("lock")
  private boolean started;

  @GuardedBy("lock")
  private @Nullable FileWatcher watcher;

  private ReloadableTls(
    boolean server,
    String role,
    boolean reload,
    SslContext sslContext,
    List<Path> watchedFiles,
    @Nullable Path certPath,
    @Nullable Path keyPath,
    @Nullable Path trustPath,
    @Nullable String bundleName,
    @Nullable SslBundles sslBundles,
    @Nullable DelegatingKeyManager keyManager,
    @Nullable DelegatingTrustManager trustManager
  ) {
    this.server = server;
    this.role = role;
    this.reload = reload;
    this.sslContext = sslContext;
    this.watchedFiles = watchedFiles;
    this.certPath = certPath;
    this.keyPath = keyPath;
    this.trustPath = trustPath;
    this.bundleName = bundleName;
    this.sslBundles = sslBundles;
    this.keyManager = keyManager;
    this.trustManager = trustManager;
  }

  /** Builds reloadable server TLS/mTLS credentials; key material is mandatory. */
  public static ReloadableTls forServer(TransportProperties.Tls tls, @Nullable SslBundles sslBundles) {
    return create(true, "server", tls, sslBundles);
  }

  /** Builds reloadable client TLS/mTLS credentials; key and trust material are optional. */
  public static ReloadableTls forClient(TransportProperties.Tls tls, @Nullable SslBundles sslBundles) {
    return create(false, "client", tls, sslBundles);
  }

  private static ReloadableTls create(
    boolean server,
    String role,
    TransportProperties.Tls tls,
    @Nullable SslBundles sslBundles
  ) {
    String rawBundle = trimToNull(tls.getBundle());
    String rawCert = trimToNull(tls.getCertChain());
    String rawKey = trimToNull(tls.getPrivateKey());
    String rawTrust = trimToNull(tls.getTrustCert());

    if (rawBundle != null && (rawCert != null || rawKey != null || rawTrust != null)) {
      throw new IllegalArgumentException(
        "zeta.transport.tls.bundle cannot be combined with cert-chain, private-key, or trust-cert"
      );
    }
    if ((rawCert == null) != (rawKey == null)) {
      throw new IllegalArgumentException(
        "zeta.transport.tls.cert-chain and zeta.transport.tls.private-key must both be set"
      );
    }

    Path keyPath = null;
    Path certPath = null;
    Path trustPath = null;
    SslBundle initialBundle;
    List<Path> watchedFiles = List.of();
    if (rawBundle != null) {
      if (sslBundles == null) {
        throw new IllegalStateException("zeta.transport.tls.bundle requires a Spring Boot SslBundles bean");
      }
      initialBundle = sslBundles.getBundle(rawBundle);
    } else {
      if (server && rawCert == null) {
        throw new IllegalArgumentException(
          "zeta.transport.tls.cert-chain and zeta.transport.tls.private-key are required when TLS is enabled on the Worker"
        );
      }
      certPath = rawCert != null ? Path.of(rawCert) : null;
      keyPath = rawKey != null ? Path.of(rawKey) : null;
      trustPath = rawTrust != null ? Path.of(rawTrust) : null;
      List<Path> files = new ArrayList<>(3);
      if (certPath != null) {
        files.add(certPath);
      }
      if (keyPath != null) {
        files.add(keyPath);
      }
      if (trustPath != null) {
        files.add(trustPath);
      }
      watchedFiles = List.copyOf(files);
      try {
        initialBundle = watchedFiles.isEmpty() ? null : loadPemBundle(certPath, keyPath, trustPath);
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to load " + role + " TLS credentials", e);
      }
    }

    X509ExtendedKeyManager initialKm = initialBundle != null ? extractKeyManager(initialBundle) : null;
    X509ExtendedTrustManager initialTm = initialBundle != null ? extractTrustManager(initialBundle) : null;
    if (server && initialKm == null) {
      throw new IllegalArgumentException("Worker TLS credentials must include a certificate chain and private key");
    }

    DelegatingKeyManager keyManager = initialKm != null ? new DelegatingKeyManager(initialKm) : null;
    DelegatingTrustManager trustManager = initialTm != null ? new DelegatingTrustManager(initialTm) : null;
    SslContext sslContext = buildSslContext(server, keyManager, trustManager);
    return new ReloadableTls(
      server,
      role,
      tls.isReload(),
      sslContext,
      watchedFiles,
      certPath,
      keyPath,
      trustPath,
      rawBundle,
      sslBundles,
      keyManager,
      trustManager
    );
  }

  /** Returns the shared Netty {@link SslContext} wired to the live delegating managers. */
  public SslContext sslContext() {
    return sslContext;
  }

  /** Returns whether new server handshakes require a trusted client certificate (mTLS). */
  public boolean requiresClientAuth() {
    return server && trustManager != null;
  }

  /**
   * Starts credential watching when reload is enabled. Idempotent and ignored after {@link #close()}.
   *
   * @throws IOException if opening the filesystem {@code WatchService} fails
   */
  public void start() throws IOException {
    lock.lock();
    try {
      if (closed || started || !reload) {
        return;
      }
      if (bundleName != null && sslBundles != null) {
        sslBundles.addBundleUpdateHandler(bundleName, this::applyBundle);
        started = true;
        return;
      }
      if (!watchedFiles.isEmpty()) {
        FileWatcher created = new FileWatcher("tls-" + role, watchedFiles, this::reloadPem);
        try {
          created.start();
        } catch (RuntimeException | Error e) {
          created.close();
          throw e;
        }
        this.watcher = created;
        this.started = true;
        return;
      }
      started = true;
    } finally {
      lock.unlock();
    }
  }

  /** Stops the PEM file watcher and ignores subsequent {@link SslBundles} callbacks. Idempotent. */
  @Override
  public void close() {
    FileWatcher active;
    lock.lock();
    try {
      if (closed) {
        return;
      }
      closed = true;
      active = watcher;
      watcher = null;
    } finally {
      lock.unlock();
    }
    if (active != null) {
      active.close();
    }
  }

  private void reloadPem() {
    if (closed) {
      return;
    }
    try {
      applyBundle(loadPemBundle(certPath, keyPath, trustPath));
    } catch (IOException | RuntimeException e) {
      log.warn("Failed to reload {} TLS PEM credentials; retaining previous credentials", role, e);
    }
  }

  private void applyBundle(SslBundle bundle) {
    lock.lock();
    try {
      if (closed) {
        return;
      }
      X509ExtendedKeyManager nextKm;
      X509ExtendedTrustManager nextTm;
      try {
        nextKm = keyManager != null ? extractKeyManager(bundle) : null;
        nextTm = trustManager != null ? extractTrustManager(bundle) : null;
      } catch (RuntimeException e) {
        log.warn("Failed to parse reloaded {} TLS credentials; retaining previous credentials", role, e);
        return;
      }
      if (keyManager != null && nextKm == null) {
        log.warn("Reloaded {} TLS credentials omitted key material; retaining previous credentials", role);
        return;
      }
      if (trustManager != null && nextTm == null) {
        log.warn("Reloaded {} TLS credentials omitted trust material; retaining previous credentials", role);
        return;
      }
      if (keyManager != null) {
        keyManager.update(Objects.requireNonNull(nextKm));
      }
      if (trustManager != null) {
        trustManager.update(Objects.requireNonNull(nextTm));
      }
      log.info("Reloaded {} TLS credentials", role);
    } finally {
      lock.unlock();
    }
  }

  private static SslContext buildSslContext(
    boolean server,
    @Nullable DelegatingKeyManager keyManager,
    @Nullable DelegatingTrustManager trustManager
  ) {
    try {
      SslContextBuilder builder;
      if (server) {
        builder = SslContextBuilder.forServer(keyManager);
        if (trustManager != null) {
          builder.trustManager(trustManager).clientAuth(ClientAuth.REQUIRE);
        }
      } else {
        builder = SslContextBuilder.forClient();
        if (keyManager != null) {
          builder.keyManager(keyManager);
        }
        if (trustManager != null) {
          builder.trustManager(trustManager);
        }
      }
      return GrpcSslContexts.configure(builder, SslProvider.JDK).build();
    } catch (SSLException e) {
      throw new UncheckedIOException("Failed to build TLS SSLContext", e);
    }
  }

  private static SslBundle loadPemBundle(
    @Nullable Path certPath,
    @Nullable Path keyPath,
    @Nullable Path trustPath
  ) throws IOException {
    PemSslStoreDetails keyDetails = null;
    if (certPath != null && keyPath != null) {
      String certPem = Files.readString(certPath, StandardCharsets.UTF_8);
      String keyPem = Files.readString(keyPath, StandardCharsets.UTF_8);
      keyDetails = PemSslStoreDetails.forCertificate(certPem).withPrivateKey(keyPem);
    }
    PemSslStoreDetails trustDetails = null;
    if (trustPath != null) {
      trustDetails = PemSslStoreDetails.forCertificates(Files.readString(trustPath, StandardCharsets.UTF_8));
    }
    return SslBundle.of(new PemSslStoreBundle(keyDetails, trustDetails));
  }

  private static @Nullable X509ExtendedKeyManager extractKeyManager(SslBundle bundle) {
    if (bundle.getStores().getKeyStore() == null) {
      return null;
    }
    for (KeyManager manager : bundle.getManagers().getKeyManagers()) {
      if (manager instanceof X509ExtendedKeyManager x509) {
        return x509;
      }
    }
    return null;
  }

  private static @Nullable X509ExtendedTrustManager extractTrustManager(SslBundle bundle) {
    if (bundle.getStores().getTrustStore() == null) {
      return null;
    }
    for (TrustManager manager : bundle.getManagers().getTrustManagers()) {
      if (manager instanceof X509ExtendedTrustManager x509) {
        return x509;
      }
    }
    return null;
  }

  private static @Nullable String trimToNull(@Nullable String value) {
    if (value == null) {
      return null;
    }
    String trimmed = value.trim();
    return trimmed.isEmpty() ? null : trimmed;
  }

  /**
   * Key manager tagging chosen aliases with a generation prefix so an in-flight handshake pairs its
   * certificate chain and private key from the same snapshot even across a concurrent rotation.
   */
  private static final class DelegatingKeyManager extends X509ExtendedKeyManager {

    private final AtomicLong generations = new AtomicLong();

    private volatile KeyState current;
    private volatile @Nullable KeyState previous;

    private DelegatingKeyManager(X509ExtendedKeyManager initial) {
      this.current = new KeyState("0:", initial);
    }

    private void update(X509ExtendedKeyManager next) {
      previous = current;
      current = new KeyState(generations.incrementAndGet() + ":", next);
    }

    @Override
    public String @Nullable [] getClientAliases(String keyType, Principal @Nullable [] issuers) {
      return current.manager().getClientAliases(keyType, issuers);
    }

    @Override
    public @Nullable String chooseClientAlias(
      String[] keyType,
      Principal @Nullable [] issuers,
      @Nullable Socket socket
    ) {
      KeyState state = current;
      return wrapAlias(state, state.manager().chooseClientAlias(keyType, issuers, socket));
    }

    @Override
    public String @Nullable [] getServerAliases(String keyType, Principal @Nullable [] issuers) {
      return current.manager().getServerAliases(keyType, issuers);
    }

    @Override
    public @Nullable String chooseServerAlias(String keyType, Principal @Nullable [] issuers, @Nullable Socket socket) {
      KeyState state = current;
      return wrapAlias(state, state.manager().chooseServerAlias(keyType, issuers, socket));
    }

    @Override
    public X509Certificate @Nullable [] getCertificateChain(String alias) {
      ResolvedAlias resolved = resolve(alias);
      return resolved.manager().getCertificateChain(resolved.alias());
    }

    @Override
    public @Nullable PrivateKey getPrivateKey(String alias) {
      ResolvedAlias resolved = resolve(alias);
      return resolved.manager().getPrivateKey(resolved.alias());
    }

    @Override
    public @Nullable String chooseEngineClientAlias(
      String[] keyType,
      Principal @Nullable [] issuers,
      @Nullable SSLEngine engine
    ) {
      KeyState state = current;
      return wrapAlias(state, state.manager().chooseEngineClientAlias(keyType, issuers, engine));
    }

    @Override
    public @Nullable String chooseEngineServerAlias(
      String keyType,
      Principal @Nullable [] issuers,
      @Nullable SSLEngine engine
    ) {
      KeyState state = current;
      return wrapAlias(state, state.manager().chooseEngineServerAlias(keyType, issuers, engine));
    }

    private static @Nullable String wrapAlias(KeyState state, @Nullable String alias) {
      return alias == null ? null : state.prefix() + alias;
    }

    private ResolvedAlias resolve(String alias) {
      KeyState active = current;
      if (alias.startsWith(active.prefix())) {
        return new ResolvedAlias(active.manager(), alias.substring(active.prefix().length()));
      }
      KeyState prior = previous;
      if (prior != null && alias.startsWith(prior.prefix())) {
        return new ResolvedAlias(prior.manager(), alias.substring(prior.prefix().length()));
      }
      return new ResolvedAlias(active.manager(), alias);
    }

    private record KeyState(String prefix, X509ExtendedKeyManager manager) {}

    private record ResolvedAlias(X509ExtendedKeyManager manager, String alias) {}
  }

  /** Trust manager forwarding every verification and accepted-issuer query to the latest delegate. */
  private static final class DelegatingTrustManager extends X509ExtendedTrustManager {

    private volatile X509ExtendedTrustManager delegate;

    private DelegatingTrustManager(X509ExtendedTrustManager initial) {
      this.delegate = initial;
    }

    private void update(X509ExtendedTrustManager next) {
      this.delegate = next;
    }

    @Override
    public void checkClientTrusted(
      X509Certificate[] chain,
      String authType,
      Socket socket
    ) throws CertificateException {
      delegate.checkClientTrusted(chain, authType, socket);
    }

    @Override
    public void checkServerTrusted(
      X509Certificate[] chain,
      String authType,
      Socket socket
    ) throws CertificateException {
      delegate.checkServerTrusted(chain, authType, socket);
    }

    @Override
    public void checkClientTrusted(
      X509Certificate[] chain,
      String authType,
      SSLEngine engine
    ) throws CertificateException {
      delegate.checkClientTrusted(chain, authType, engine);
    }

    @Override
    public void checkServerTrusted(
      X509Certificate[] chain,
      String authType,
      SSLEngine engine
    ) throws CertificateException {
      delegate.checkServerTrusted(chain, authType, engine);
    }

    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
      delegate.checkClientTrusted(chain, authType);
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
      delegate.checkServerTrusted(chain, authType);
    }

    @Override
    public X509Certificate[] getAcceptedIssuers() {
      return delegate.getAcceptedIssuers();
    }
  }
}
