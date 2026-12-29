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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.util.FileWatcher;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.worker.detection.rule.RuleReloader;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.bind.BindResult;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.env.Environment;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.ByteArrayResource;

/**
 * Loads and watches a Worker YAML file for rule, auth-token, and client-identity allowlist updates
 * and publishes validated snapshots atomically without restarting the process.
 *
 * <p>Resolves the watched path from {@code zeta.worker.rules-file} when non-blank, otherwise from
 * the first existing {@code file:} entry in {@code spring.config.additional-location}. Omitting
 * {@code zeta.worker.defaults} or {@code zeta.worker.rules} in the watched file falls back to the
 * startup baseline captured from inline/inherited configuration, while an explicit {@code rules: []}
 * clears rules; omitting {@code auth-tokens} or {@code allowed-client-identities} preserves the
 * last applied access list. Automatic watcher reloads log a warning and keep active state on
 * failure, while explicit {@link #reload()} calls propagate {@link IllegalStateException}.
 */
@Internal
@Slf4j
public final class WorkerConfigReloader implements RuleReloader, AutoCloseable, SmartLifecycle {

  /** Stops after {@code DecisionDispatcher} ({@code MAX_VALUE - 20}) and before bean destruction. */
  public static final int PHASE = Integer.MAX_VALUE - 30;

  private static final String ALLOWED_CLIENT_IDENTITIES_PREFIX = "zeta.transport.tls.allowed-client-identities";
  private static final String ADDITIONAL_LOCATION_ENV = "SPRING_CONFIG_ADDITIONAL_LOCATION";
  private static final String ADDITIONAL_LOCATION_PROP = "spring.config.additional-location";
  private static final String AUTH_TOKENS_PREFIX = "zeta.transport.auth-tokens";
  private static final String DEFAULTS_PREFIX = "zeta.worker.defaults";
  private static final String RULES_PREFIX = "zeta.worker.rules";
  private static final String OPTIONAL_PREFIX = "optional:";
  private static final String FILE_PREFIX = "file:";

  private final ReentrantLock lifecycleLock = new ReentrantLock();
  private final ReentrantLock reloadLock = new ReentrantLock();
  private final WorkerProperties.RuleDefaults baseDefaults;
  private final List<WorkerProperties.RuleSpec> baseRules;
  private final Consumer<List<String>> identityUpdater;
  private final byte @Nullable [] initialFingerprint;
  private final Consumer<List<String>> tokenUpdater;
  private final RuleResolver ruleResolver;
  private final @Nullable Path rulesPath;
  private final WindowGeometry window;
  private final boolean seeded;

  @GuardedBy("reloadLock")
  private List<String> lastAppliedIdentities;

  @GuardedBy("reloadLock")
  private List<String> lastAppliedTokens;

  @GuardedBy("lifecycleLock")
  private @Nullable FileWatcher watcher;

  private volatile boolean running;

  public WorkerConfigReloader(
    @Nullable Path rulesPath,
    WindowGeometry window,
    RuleResolver ruleResolver,
    GrpcWorkerServer grpcWorkerServer,
    List<String> initialAuthTokens,
    List<String> initialClientIdentities
  ) {
    this(
      rulesPath,
      window,
      ruleResolver,
      new WorkerProperties.RuleDefaults(),
      List.of(),
      grpcWorkerServer::updateAuthTokens,
      initialAuthTokens,
      grpcWorkerServer::updateAllowedClientIdentities,
      initialClientIdentities,
      false,
      null
    );
  }

  public WorkerConfigReloader(
    @Nullable Path rulesPath,
    WindowGeometry window,
    RuleResolver ruleResolver,
    Consumer<List<String>> tokenUpdater,
    List<String> initialAuthTokens,
    Consumer<List<String>> identityUpdater,
    List<String> initialClientIdentities
  ) {
    this(
      rulesPath,
      window,
      ruleResolver,
      new WorkerProperties.RuleDefaults(),
      List.of(),
      tokenUpdater,
      initialAuthTokens,
      identityUpdater,
      initialClientIdentities,
      false,
      null
    );
  }

  public WorkerConfigReloader(
    @Nullable Path rulesPath,
    WindowGeometry window,
    RuleResolver ruleResolver,
    WorkerProperties.RuleDefaults baseDefaults,
    List<WorkerProperties.RuleSpec> baseRules,
    Consumer<List<String>> tokenUpdater,
    List<String> initialAuthTokens,
    Consumer<List<String>> identityUpdater,
    List<String> initialClientIdentities,
    boolean seeded,
    byte @Nullable [] initialFingerprint
  ) {
    this.window = window;
    this.seeded = seeded;
    this.rulesPath = rulesPath;
    this.ruleResolver = ruleResolver;
    this.tokenUpdater = tokenUpdater;
    this.identityUpdater = identityUpdater;
    this.baseDefaults = copyDefaults(baseDefaults);
    this.baseRules = List.copyOf(baseRules);
    this.lastAppliedTokens = List.copyOf(initialAuthTokens);
    this.lastAppliedIdentities = List.copyOf(initialClientIdentities);
    this.initialFingerprint = initialFingerprint == null ? null : initialFingerprint.clone();
  }

  /** Validated snapshot parsed from one reloadable Worker YAML file. */
  record LoadedConfig(
    RuleSet ruleSet,
    @Nullable List<String> authTokens,
    @Nullable List<String> allowedClientIdentities,
    byte[] fingerprint
  ) {}

  /** Normalizes an explicitly configured {@code rules-file} path, or returns {@code null} when blank. */
  static @Nullable Path normalizeExplicitRulesPath(@Nullable String rulesFile) {
    return rulesFile == null || rulesFile.isBlank() ? null : Path.of(rulesFile.trim()).toAbsolutePath().normalize();
  }

  /**
   * Resolves the reloadable YAML file from {@code zeta.worker.rules-file} or the first existing
   * {@code file:} location in {@code spring.config.additional-location}.
   */
  static @Nullable Path resolveRulesPath(WorkerProperties properties, Environment environment) {
    Path explicit = normalizeExplicitRulesPath(properties.getRulesFile());
    if (explicit != null) {
      return explicit;
    }
    String locations = environment.getProperty(ADDITIONAL_LOCATION_PROP);
    if (locations == null || locations.isBlank()) {
      locations = environment.getProperty(ADDITIONAL_LOCATION_ENV);
    }
    if (locations == null || locations.isBlank()) {
      return null;
    }
    for (String raw : locations.split(",")) {
      Path resolved = resolveFileLocation(raw.trim());
      if (resolved != null) {
        return resolved;
      }
    }
    return null;
  }

  private static @Nullable Path resolveFileLocation(String entry) {
    if (entry.isEmpty()) {
      return null;
    }
    String value = entry.startsWith(OPTIONAL_PREFIX) ? entry.substring(OPTIONAL_PREFIX.length()).trim() : entry;
    if (!value.startsWith(FILE_PREFIX)) {
      return null;
    }
    String pathText = value.substring(FILE_PREFIX.length()).trim();
    if (pathText.isEmpty()) {
      return null;
    }
    Path candidate;
    try {
      candidate = Path.of(pathText).toAbsolutePath().normalize();
    } catch (InvalidPathException e) {
      log.warn("Ignoring invalid spring.config.additional-location path '{}'", pathText, e);
      return null;
    }
    if (Files.isDirectory(candidate)) {
      Path yml = candidate.resolve("application.yml");
      if (Files.isRegularFile(yml)) {
        return yml;
      }
      Path yaml = candidate.resolve("application.yaml");
      return Files.isRegularFile(yaml) ? yaml : null;
    }
    return Files.isRegularFile(candidate) ? candidate : null;
  }

  @Override
  public @Nullable Path sourcePath() {
    return rulesPath;
  }

  @Override
  public ReloadResult reload() {
    reloadLock.lock();
    try {
      if (rulesPath == null) {
        throw new IllegalStateException("no reloadable rules file is configured");
      }
      return reloadFrom(rulesPath);
    } finally {
      reloadLock.unlock();
    }
  }

  private void onFileChanged() {
    reloadLock.lock();
    try {
      if (rulesPath == null) {
        return;
      }
      try {
        reloadFrom(rulesPath);
      } catch (RuntimeException e) {
        log.warn(
          "Automatic reload from '{}' failed; keeping active rules, auth tokens, and client identities: {}",
          rulesPath,
          e.getMessage()
        );
      }
    } finally {
      reloadLock.unlock();
    }
  }

  /**
   * Parses and validates rules, auth tokens, and client-identity allowlists from one read of
   * {@code path}, returning the exact {@link FileWatcher} fingerprint of those bytes.
   */
  static LoadedConfig loadConfig(
    Path path,
    WindowGeometry window,
    WorkerProperties.RuleDefaults baseDefaults,
    List<WorkerProperties.RuleSpec> baseRules,
    boolean emitRuleWarnings
  ) {
    byte[] rawBytes;
    try {
      rawBytes = Files.readAllBytes(path);
    } catch (IOException e) {
      throw new IllegalStateException("failed to load rules file '" + path + "': " + messageOf(e), e);
    }
    byte[] fingerprint = FileWatcher.fingerprint(path, rawBytes);
    Binder binder = loadBinder(path, rawBytes);
    try {
      BindResult<WorkerProperties.RuleDefaults> boundDefaults = binder.bind(
        DEFAULTS_PREFIX,
        WorkerProperties.RuleDefaults.class
      );
      WorkerProperties.RuleDefaults defaults = boundDefaults.isBound() ? boundDefaults.get() : baseDefaults;
      BindResult<List<WorkerProperties.RuleSpec>> boundRules = binder.bind(
        RULES_PREFIX,
        Bindable.listOf(WorkerProperties.RuleSpec.class)
      );
      List<WorkerProperties.RuleSpec> rules = boundRules.isBound() ? boundRules.get() : baseRules;
      RuleSet ruleSet = DetectionSettings.resolveRuleSet(window, defaults, rules, emitRuleWarnings);

      BindResult<List<String>> boundTokens = binder.bind(AUTH_TOKENS_PREFIX, Bindable.listOf(String.class));
      List<String> authTokens = boundTokens.isBound()
        ? TransportProperties.requireNormalizedAuthTokens(AUTH_TOKENS_PREFIX, boundTokens.get())
        : null;
      BindResult<List<String>> boundIdentities = binder.bind(
        ALLOWED_CLIENT_IDENTITIES_PREFIX,
        Bindable.listOf(String.class)
      );
      List<String> clientIdentities = boundIdentities.isBound()
        ? TransportProperties.requireNormalizedClientIdentities(ALLOWED_CLIENT_IDENTITIES_PREFIX, boundIdentities.get())
        : null;
      return new LoadedConfig(ruleSet, authTokens, clientIdentities, fingerprint);
    } catch (RuntimeException e) {
      throw new IllegalStateException("invalid configuration in '" + path + "': " + messageOf(e), e);
    }
  }

  /**
   * Loads an explicit startup {@code rules-file} when present, failing fast on invalid YAML or
   * configuration. Missing files log a warning and return {@code null} so inline/default settings
   * remain active until the file appears.
   */
  static @Nullable LoadedConfig loadStartupConfig(
    Path path,
    WindowGeometry window,
    String tenant,
    WorkerProperties.RuleDefaults baseDefaults,
    List<WorkerProperties.RuleSpec> baseRules
  ) {
    if (!Files.isRegularFile(path)) {
      log.warn(
        "Configured rules-file '{}' for tenant '{}' does not exist at startup; using inline/default configuration until it appears",
        path,
        tenant
      );
      return null;
    }
    return loadConfig(path, window, baseDefaults, baseRules, false);
  }

  private static Binder loadBinder(Path path, byte[] rawBytes) {
    List<PropertySource<?>> sources;
    try {
      sources = new YamlPropertySourceLoader().load(
        "zeta-worker-reload",
        new ByteArrayResource(rawBytes, path.toString())
      );
    } catch (IOException | RuntimeException e) {
      throw new IllegalStateException("failed to load rules file '" + path + "': " + messageOf(e), e);
    }
    return new Binder(ConfigurationPropertySources.from(sources));
  }

  private static WorkerProperties.RuleDefaults copyDefaults(WorkerProperties.RuleDefaults source) {
    WorkerProperties.RuleDefaults copy = new WorkerProperties.RuleDefaults();
    copy.setHotQps(source.getHotQps());
    copy.setHotShare(source.getHotShare());
    copy.setSurgeRatio(source.getSurgeRatio());
    copy.setCoolQps(source.getCoolQps());
    copy.setCoolFor(source.getCoolFor());
    copy.setCoolAfter(source.getCoolAfter());
    return copy;
  }

  @GuardedBy("reloadLock")
  private ReloadResult reloadFrom(Path path) {
    LoadedConfig loaded = loadConfig(path, window, baseDefaults, baseRules, true);

    // Apply identities first so a non-empty allowlist on a non-mTLS server aborts before rules or tokens change.
    boolean identitiesUpdated = false;
    List<String> newIdentities = loaded.allowedClientIdentities();
    if (newIdentities != null && !newIdentities.equals(lastAppliedIdentities)) {
      identityUpdater.accept(newIdentities);
      lastAppliedIdentities = newIdentities;
      identitiesUpdated = true;
      log.info("Reloaded transport allowed client identities from '{}': count={}", path, newIdentities.size());
    }

    RuleSet newRuleSet = loaded.ruleSet();
    boolean rulesReloaded = ruleResolver.reload(newRuleSet, false);
    if (rulesReloaded) {
      log.info(
        "Reloaded rules from '{}': rules={}, rulesHash={}, reloads={}",
        path,
        newRuleSet.rules().size(),
        newRuleSet.hash(),
        ruleResolver.reloadCount()
      );
    }

    boolean tokensUpdated = false;
    List<String> newTokens = loaded.authTokens();
    if (newTokens != null && !newTokens.equals(lastAppliedTokens)) {
      tokenUpdater.accept(newTokens);
      lastAppliedTokens = newTokens;
      tokensUpdated = true;
      log.info("Reloaded transport auth tokens from '{}': count={}", path, newTokens.size());
    }

    boolean reloaded = rulesReloaded || tokensUpdated || identitiesUpdated;
    return new ReloadResult(reloaded, ruleResolver.hash(), ruleResolver.ruleCount(), ruleResolver.reloadCount());
  }

  private static String messageOf(Throwable error) {
    String message = error.getMessage();
    return message != null && !message.isBlank() ? message : error.getClass().getSimpleName();
  }

  @Override
  public void start() {
    lifecycleLock.lock();
    try {
      if (running || rulesPath == null) {
        return;
      }
      Path parent = rulesPath.getParent();
      if (parent == null || !Files.isDirectory(parent)) {
        log.warn("Rules file parent directory does not exist; skipping watcher for '{}'", rulesPath);
        return;
      }
      FileWatcher created;
      try {
        created = seeded
          ? FileWatcher.seeded("rules", List.of(rulesPath), this::onFileChanged, initialFingerprint)
          : new FileWatcher("rules", List.of(rulesPath), this::onFileChanged);
      } catch (IOException e) {
        log.warn("Failed to start watcher for '{}'; automatic reload disabled: {}", rulesPath, messageOf(e));
        return;
      }
      try {
        created.start();
      } catch (RuntimeException | Error e) {
        created.close();
        throw e;
      }
      this.watcher = created;
      this.running = true;
      log.info("Watching Worker rules file '{}'", rulesPath);
    } finally {
      lifecycleLock.unlock();
    }
  }

  @Override
  public void stop() {
    close();
  }

  @Override
  public void close() {
    lifecycleLock.lock();
    try {
      closeWatcher();
    } finally {
      lifecycleLock.unlock();
    }
  }

  @GuardedBy("lifecycleLock")
  private void closeWatcher() {
    running = false;
    FileWatcher active = watcher;
    watcher = null;
    if (active != null) {
      active.close();
    }
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  @Override
  public int getPhase() {
    return PHASE;
  }
}
