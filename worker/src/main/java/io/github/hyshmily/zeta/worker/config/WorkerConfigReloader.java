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
import org.springframework.core.io.FileSystemResource;

/**
 * Watches a Worker YAML file for rule and auth-token updates and publishes validated snapshots
 * atomically without restarting the process.
 *
 * <p>Resolves the watched path from {@code zeta.worker.rules-file} when non-blank, otherwise from
 * the first existing {@code file:} entry in {@code spring.config.additional-location}. Automatic
 * watcher reloads log a warning and keep the active rules and tokens on failure; explicit
 * {@link #reload()} calls propagate {@link IllegalStateException}.
 */
@Internal
@Slf4j
public final class WorkerConfigReloader implements RuleReloader, AutoCloseable, SmartLifecycle {

  /** Stops after {@code DecisionDispatcher} ({@code MAX_VALUE - 20}) and before bean destruction. */
  public static final int PHASE = Integer.MAX_VALUE - 30;

  private static final String ADDITIONAL_LOCATION_ENV = "SPRING_CONFIG_ADDITIONAL_LOCATION";
  private static final String ADDITIONAL_LOCATION_PROP = "spring.config.additional-location";
  private static final String AUTH_TOKENS_PREFIX = "zeta.transport.auth-tokens";
  private static final String DEFAULTS_PREFIX = "zeta.worker.defaults";
  private static final String RULES_PREFIX = "zeta.worker.rules";
  private static final String OPTIONAL_PREFIX = "optional:";
  private static final String FILE_PREFIX = "file:";

  private final ReentrantLock lifecycleLock = new ReentrantLock();
  private final ReentrantLock reloadLock = new ReentrantLock();
  private final Consumer<List<String>> tokenUpdater;
  private final RuleResolver ruleResolver;
  private final @Nullable Path rulesPath;
  private final WindowGeometry window;

  @GuardedBy("reloadLock")
  private List<String> lastAppliedTokens;

  @GuardedBy("lifecycleLock")
  private @Nullable FileWatcher watcher;

  private volatile boolean running;

  public WorkerConfigReloader(
    WorkerProperties properties,
    Environment environment,
    WindowGeometry window,
    RuleResolver ruleResolver,
    GrpcWorkerServer grpcWorkerServer,
    List<String> initialAuthTokens
  ) {
    this(
      resolveRulesPath(properties, environment),
      window,
      ruleResolver,
      grpcWorkerServer::updateAuthTokens,
      initialAuthTokens
    );
  }

  public WorkerConfigReloader(
    @Nullable Path rulesPath,
    WindowGeometry window,
    RuleResolver ruleResolver,
    GrpcWorkerServer grpcWorkerServer,
    List<String> initialAuthTokens
  ) {
    this(rulesPath, window, ruleResolver, grpcWorkerServer::updateAuthTokens, initialAuthTokens);
  }

  public WorkerConfigReloader(
    @Nullable Path rulesPath,
    WindowGeometry window,
    RuleResolver ruleResolver,
    Consumer<List<String>> tokenUpdater,
    List<String> initialAuthTokens
  ) {
    this.window = window;
    this.rulesPath = rulesPath;
    this.ruleResolver = ruleResolver;
    this.tokenUpdater = tokenUpdater;
    this.lastAppliedTokens = List.copyOf(initialAuthTokens);
  }

  /**
   * Resolves the reloadable YAML file from {@code zeta.worker.rules-file} or the first existing
   * {@code file:} location in {@code spring.config.additional-location}.
   */
  static @Nullable Path resolveRulesPath(WorkerProperties properties, Environment environment) {
    String explicit = properties.getRulesFile();
    if (!explicit.isBlank()) {
      return Path.of(explicit.trim()).toAbsolutePath().normalize();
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
          "Automatic reload from '{}' failed; keeping active rules and auth tokens: {}",
          rulesPath,
          e.getMessage()
        );
      }
    } finally {
      reloadLock.unlock();
    }
  }

  @GuardedBy("reloadLock")
  private ReloadResult reloadFrom(Path path) {
    List<PropertySource<?>> sources;
    try {
      sources = new YamlPropertySourceLoader().load("zeta-worker-reload", new FileSystemResource(path));
    } catch (IOException | RuntimeException e) {
      throw new IllegalStateException("failed to load rules file '" + path + "': " + messageOf(e), e);
    }

    Binder binder = new Binder(ConfigurationPropertySources.from(sources));
    RuleSet newRuleSet;
    List<String> newTokens = null;
    try {
      WorkerProperties.RuleDefaults defaults = binder
        .bind(DEFAULTS_PREFIX, WorkerProperties.RuleDefaults.class)
        .orElseGet(WorkerProperties.RuleDefaults::new);
      List<WorkerProperties.RuleSpec> rules = binder
        .bind(RULES_PREFIX, Bindable.listOf(WorkerProperties.RuleSpec.class))
        .orElseGet(List::of);
      newRuleSet = DetectionSettings.resolveRuleSet(window, defaults, rules);

      BindResult<List<String>> boundTokens = binder.bind(AUTH_TOKENS_PREFIX, Bindable.listOf(String.class));
      if (boundTokens.isBound()) {
        newTokens = validateAuthTokens(boundTokens.get());
      }
    } catch (RuntimeException e) {
      throw new IllegalStateException("invalid configuration in '" + path + "': " + messageOf(e), e);
    }

    boolean reloaded = ruleResolver.reload(newRuleSet);
    if (reloaded) {
      log.info(
        "Reloaded rules from '{}': rules={}, rulesHash={}, reloads={}",
        path,
        newRuleSet.rules().size(),
        newRuleSet.hash(),
        ruleResolver.reloadCount()
      );
    }
    if (newTokens != null && !newTokens.equals(lastAppliedTokens)) {
      tokenUpdater.accept(newTokens);
      lastAppliedTokens = newTokens;
      log.info("Reloaded transport auth tokens from '{}': count={}", path, newTokens.size());
    }
    return new ReloadResult(reloaded, ruleResolver.hash(), ruleResolver.ruleCount(), ruleResolver.reloadCount());
  }

  private static List<String> validateAuthTokens(List<String> tokens) {
    TransportProperties probe = new TransportProperties();
    probe.setAuthTokens(tokens);
    if (!probe.isAuthTokensValid()) {
      throw new IllegalStateException("zeta.transport.auth-tokens must not be null or contain blank entries");
    }
    return probe.normalizedAuthTokens();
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
        created = new FileWatcher("rules", List.of(rulesPath), this::onFileChanged);
        created.start();
      } catch (IOException e) {
        log.warn("Failed to start watcher for '{}'; automatic reload disabled: {}", rulesPath, messageOf(e));
        return;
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
    lifecycleLock.lock();
    try {
      closeWatcher();
    } finally {
      lifecycleLock.unlock();
    }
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
