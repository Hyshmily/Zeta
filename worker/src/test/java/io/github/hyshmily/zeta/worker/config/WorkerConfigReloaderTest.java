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

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleReloader;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

/** Path resolution, live file watching, auth-token rotation, and rollback invariants for {@link WorkerConfigReloader}. */
@ZetaContractTest
class WorkerConfigReloaderTest {

  private static final WindowGeometry WINDOW = WindowGeometry.of(1_000L, 16);

  @TempDir
  Path tempDir;

  private static RuleResolver newResolver() {
    WorkerProperties props = new WorkerProperties();
    props.getDefaults().setHotQps(100);
    props.getDefaults().setCoolQps(10);
    props.getDefaults().setCoolFor(Duration.ofSeconds(2));
    RuleSet initial = DetectionSettings.resolveRuleSet(WINDOW, props.getDefaults(), List.of());
    return new RuleResolver(initial, 64, new WorkerDetectionMetrics(null), WINDOW, null);
  }

  private static GrpcWorkerServer newServer(List<String> initialTokens) {
    return new GrpcWorkerServer(
      GrpcWorkerServer.Config.singleTenant(
        0,
        "default",
        TransportTuning.of(new TransportProperties()),
        "order",
        initialTokens,
        null,
        null
      )
    );
  }

  private static WorkerConfigReloader newReloader(
    Path rulesPath,
    RuleResolver resolver,
    GrpcWorkerServer server,
    List<String> initialTokens,
    List<String> initialIdentities
  ) {
    return new WorkerConfigReloader(
      rulesPath,
      WINDOW,
      resolver,
      tokens -> server.updateAuthTokens("order", tokens),
      initialTokens,
      identities -> server.updateAllowedClientIdentities("order", identities),
      initialIdentities
    );
  }

  private static void writeAtomic(Path target, String yaml) throws IOException {
    Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
    Files.writeString(tmp, yaml, StandardCharsets.UTF_8);
    Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
  }

  private static StandardEnvironment envWith(String key, String value) {
    StandardEnvironment env = new StandardEnvironment();
    env.getPropertySources().addFirst(new MapPropertySource("test", Map.of(key, value)));
    return env;
  }

  @Test
  void resolvesExplicitRulesFileAheadOfAdditionalLocation() throws IOException {
    Path explicit = tempDir.resolve("explicit.yml");
    Path dir = Files.createDirectory(tempDir.resolve("cfg"));
    Files.writeString(dir.resolve("application.yml"), "{}\n", StandardCharsets.UTF_8);

    WorkerProperties props = new WorkerProperties();
    props.setRulesFile(explicit.toString());
    StandardEnvironment env = envWith("spring.config.additional-location", "optional:file:" + dir);

    assertThat(WorkerConfigReloader.resolveRulesPath(props, env)).isEqualTo(explicit.toAbsolutePath().normalize());
  }

  @Test
  void fallsBackToFirstExistingFileLocationInAdditionalLocation() throws IOException {
    Path emptyDir = Files.createDirectory(tempDir.resolve("empty"));
    Path yamlDir = Files.createDirectory(tempDir.resolve("yaml-dir"));
    Path yamlFile = yamlDir.resolve("application.yaml");
    Files.writeString(yamlFile, "{}\n", StandardCharsets.UTF_8);

    Path directFile = tempDir.resolve("override.yml");
    Files.writeString(directFile, "{}\n", StandardCharsets.UTF_8);

    WorkerProperties props = new WorkerProperties();
    StandardEnvironment fromDir = envWith(
      "spring.config.additional-location",
      "classpath:/config/,optional:file:" + emptyDir + ",file:" + yamlDir
    );
    assertThat(WorkerConfigReloader.resolveRulesPath(props, fromDir)).isEqualTo(yamlFile.toAbsolutePath().normalize());

    StandardEnvironment fromEnv = envWith(
      "SPRING_CONFIG_ADDITIONAL_LOCATION",
      "classpath:/missing/,optional:file:" + directFile
    );
    assertThat(WorkerConfigReloader.resolveRulesPath(props, fromEnv)).isEqualTo(
      directFile.toAbsolutePath().normalize()
    );

    StandardEnvironment none = envWith(
      "spring.config.additional-location",
      "classpath:/config/,optional:file:" + emptyDir
    );
    assertThat(WorkerConfigReloader.resolveRulesPath(props, none)).isNull();
  }

  @Test
  void skipsWatcherWhenUnconfiguredOrParentDirectoryIsMissing() {
    RuleResolver resolver = newResolver();
    try (
      GrpcWorkerServer server = newServer(List.of());
      WorkerConfigReloader unconfigured = newReloader((Path) null, resolver, server, List.of(), List.of())
    ) {
      unconfigured.start();
      assertThat(unconfigured.isRunning()).isFalse();
      assertThat(unconfigured.sourcePath()).isNull();
      assertThatThrownBy(unconfigured::reload)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no reloadable rules file");
    }

    Path missingParent = tempDir.resolve("no-such-dir").resolve("rules.yml");
    try (
      GrpcWorkerServer server = newServer(List.of());
      WorkerConfigReloader missing = newReloader(missingParent, resolver, server, List.of(), List.of())
    ) {
      missing.start();
      assertThat(missing.isRunning()).isFalse();
      assertThat(missing.sourcePath()).isEqualTo(missingParent);
    }
  }

  @Test
  void watchesFileEditsAndPreservesRuleCountersAcrossReloads() throws IOException {
    Path rulesFile = tempDir.resolve("rules.yml");
    writeAtomic(
      rulesFile,
      """
      zeta:
        worker:
          defaults:
            hot-qps: 100
            cool-qps: 10
            cool-for: 2s
          rules:
            - id: feed
              match: "feed:*"
              hot-qps: 50
              hot-share: 0.1
              cool-qps: 5
              cool-for: 2s
      """
    );

    RuleResolver resolver = newResolver();
    try (
      GrpcWorkerServer server = newServer(List.of("tok-1"));
      WorkerConfigReloader reloader = newReloader(rulesFile, resolver, server, List.of("tok-1"), List.of())
    ) {
      reloader.start();
      assertThat(reloader.isRunning()).isTrue();

      RuleReloader.ReloadResult first = reloader.reload();
      assertThat(first.reloaded()).isTrue();
      assertThat(first.rulesCount()).isEqualTo(1);
      assertThat(first.reloads()).isEqualTo(1L);
      assertThat(resolver.hasShareRules()).isTrue();

      RuleBinding before = resolver.binding("feed");
      assertThat(before).isNotNull();
      before.recordPromotion();
      assertThat(server.verifyAuthToken("order", "tok-1")).isTrue();

      RuleReloader.ReloadResult unchanged = reloader.reload();
      assertThat(unchanged.reloaded()).isFalse();
      assertThat(unchanged.reloads()).isEqualTo(1L);

      writeAtomic(
        rulesFile,
        """
        zeta:
          worker:
            defaults:
              hot-qps: 100
              cool-qps: 10
              cool-for: 2s
            rules:
              - id: feed
                match: "feed:*"
                hot-qps: 80
                hot-share: 0.2
                cool-qps: 8
                cool-for: 2s
        """
      );

      Await.until(() -> resolver.reloadCount() == 2L, Duration.ofSeconds(10));
      RuleBinding after = resolver.binding("feed");
      assertThat(after).isNotNull();
      assertThat(after.rule().hotShare()).isEqualTo(0.2d);
      assertThat(after.promotions()).isEqualTo(1L);
      assertThat(server.verifyAuthToken("order", "tok-1")).isTrue();

      reloader.stop();
      reloader.close();
      assertThat(reloader.isRunning()).isFalse();
    }
  }

  @Test
  void rotatesAuthTokensAndRejectsInvalidReloadAtomically() throws IOException {
    Path rulesFile = tempDir.resolve("rules-auth.yml");
    writeAtomic(
      rulesFile,
      """
      zeta:
        transport:
          auth-tokens:
            - "tok-new"
            - "tok-old"
        worker:
          defaults:
            hot-qps: 120
            cool-qps: 12
            cool-for: 2s
      """
    );

    RuleResolver resolver = newResolver();
    try (
      GrpcWorkerServer server = newServer(List.of("tok-old"));
      WorkerConfigReloader reloader = newReloader(rulesFile, resolver, server, List.of("tok-old"), List.of())
    ) {
      reloader.reload();
      String activeHash = resolver.hash();
      assertThat(server.verifyAuthToken("order", "tok-new")).isTrue();
      assertThat(server.verifyAuthToken("order", "tok-old")).isTrue();
      assertThat(server.verifyAuthToken("order", "tok-wrong")).isFalse();

      // Invalid auth-tokens entry must reject the whole reload without mutating rules or tokens.
      writeAtomic(
        rulesFile,
        """
        zeta:
          transport:
            auth-tokens:
              - "tok-should-not-apply"
              - "   "
          worker:
            defaults:
              hot-qps: 500
        """
      );
      assertThatThrownBy(reloader::reload)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("auth-tokens");
      assertThat(resolver.hash()).isEqualTo(activeHash);
      assertThat(server.verifyAuthToken("order", "tok-new")).isTrue();
      assertThat(server.verifyAuthToken("order", "tok-should-not-apply")).isFalse();

      // Invalid YAML keeps active snapshot on automatic watcher trigger and throws on explicit reload().
      writeAtomic(rulesFile, "zeta: [unterminated\n");
      reloader.start();
      assertThatThrownBy(reloader::reload).isInstanceOf(IllegalStateException.class);
      assertThat(resolver.hash()).isEqualTo(activeHash);

      // Empty YAML resets cleanly to default 1000 QPS rule and leaves auth tokens untouched.
      writeAtomic(rulesFile, "{}\n");
      Await.until(() -> !resolver.hash().equals(activeHash), Duration.ofSeconds(10));
      assertThat(resolver.ruleCount()).isZero();
      assertThat(server.verifyAuthToken("order", "tok-new")).isTrue();
    }
  }

  @Test
  void skipsReapplyingAndLoggingUnchangedInitialAuthTokensOnRuleOnlyReload() throws IOException {
    Path rulesFile = tempDir.resolve("rules-same-auth.yml");
    writeAtomic(
      rulesFile,
      """
      zeta:
        transport:
          auth-tokens:
            - "tok-initial"
        worker:
          defaults:
            hot-qps: 150
            cool-qps: 15
            cool-for: 2s
      """
    );
    RuleResolver resolver = newResolver();
    Logger logger = (Logger) LoggerFactory.getLogger(WorkerConfigReloader.class);
    List<String> messages = new CopyOnWriteArrayList<>();
    AppenderBase<ILoggingEvent> appender = new AppenderBase<>() {
      @Override
      protected void append(ILoggingEvent event) {
        messages.add(event.getFormattedMessage());
      }
    };
    appender.start();
    logger.addAppender(appender);
    try (
      GrpcWorkerServer server = newServer(List.of("tok-initial"));
      WorkerConfigReloader reloader = newReloader(rulesFile, resolver, server, List.of("tok-initial"), List.of())
    ) {
      assertThat(reloader.reload().reloaded()).isTrue();
      assertThat(messages).noneMatch(msg -> msg.contains("Reloaded transport auth tokens"));
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void resolvesYamlFallbackAndIgnoresInvalidOrEmptyLocationsAndAutomaticBadReload() throws IOException {
    Path ymlDir = Files.createDirectory(tempDir.resolve("yml-dir"));
    Path ymlFile = ymlDir.resolve("application.yml");
    Files.writeString(ymlFile, "{}\n", StandardCharsets.UTF_8);

    WorkerProperties props = new WorkerProperties();
    StandardEnvironment env = envWith(
      "spring.config.additional-location",
      " ,file: ,file:bad\0path,file:" + tempDir.resolve("nope.yml") + ",file:" + ymlDir
    );
    assertThat(WorkerConfigReloader.resolveRulesPath(props, env)).isEqualTo(ymlFile.toAbsolutePath().normalize());

    Path rulesFile = tempDir.resolve("auto-bad.yml");
    writeAtomic(rulesFile, "zeta:\n  worker:\n    defaults:\n      hot-qps: 120\n      cool-qps: 12\n");
    props.setRulesFile(rulesFile.toString());
    RuleResolver resolver = newResolver();
    Logger logger = (Logger) LoggerFactory.getLogger(WorkerConfigReloader.class);
    List<String> warnings = new CopyOnWriteArrayList<>();
    AppenderBase<ILoggingEvent> appender = new AppenderBase<>() {
      @Override
      protected void append(ILoggingEvent event) {
        warnings.add(event.getFormattedMessage());
      }
    };
    appender.start();
    logger.addAppender(appender);
    try (
      GrpcWorkerServer server = newServer(List.of());
      WorkerConfigReloader reloader = newReloader(
        WorkerConfigReloader.resolveRulesPath(props, env),
        resolver,
        server,
        List.of(),
        List.of()
      )
    ) {
      assertThat(reloader.getPhase()).isEqualTo(WorkerConfigReloader.PHASE);
      assertThat(reloader.reload().reloaded()).isTrue();
      String activeHash = resolver.hash();

      reloader.start();
      writeAtomic(rulesFile, "zeta: [unterminated\n");
      Await.until(
        () ->
          warnings.stream().anyMatch(msg -> msg.contains("keeping active rules, auth tokens, and client identities")),
        Duration.ofSeconds(10)
      );
      assertThat(resolver.hash()).isEqualTo(activeHash);
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void reloadsClientIdentitiesKeepsThemWhenOmittedAndRejectsInvalidUpdatesAtomically() throws IOException {
    Path rulesFile = tempDir.resolve("rules-identities.yml");
    writeAtomic(
      rulesFile,
      """
      zeta:
        transport:
          tls:
            allowed-client-identities:
              - "dns:*.orders.svc.cluster.local"
        worker:
          defaults:
            hot-qps: 120
            cool-qps: 12
            cool-for: 2s
      """
    );
    RuleResolver resolver = newResolver();
    List<List<String>> identityUpdates = new CopyOnWriteArrayList<>();
    try (
      WorkerConfigReloader reloader = new WorkerConfigReloader(
        rulesFile,
        WINDOW,
        resolver,
        ignored -> {},
        List.of("tok-1"),
        identityUpdates::add,
        List.of("cn:initial")
      )
    ) {
      reloader.reload();
      assertThat(identityUpdates).containsExactly(List.of("dns:*.orders.svc.cluster.local"));

      // Omitting allowed-client-identities leaves the active list untouched.
      writeAtomic(rulesFile, "zeta:\n  worker:\n    defaults:\n      hot-qps: 140\n      cool-qps: 14\n");
      reloader.reload();
      assertThat(identityUpdates).hasSize(1);

      // Invalid wildcard rejects the whole reload without mutating rules or identities.
      String activeHash = resolver.hash();
      writeAtomic(
        rulesFile,
        """
        zeta:
          transport:
            tls:
              allowed-client-identities:
                - "uri:*"
          worker:
            defaults:
              hot-qps: 300
        """
      );
      assertThatThrownBy(reloader::reload)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("allowed-client-identities");
      assertThat(resolver.hash()).isEqualTo(activeHash);
      assertThat(identityUpdates).hasSize(1);

      // Explicit empty list clears the allowlist.
      writeAtomic(rulesFile, "zeta:\n  transport:\n    tls:\n      allowed-client-identities: []\n");
      reloader.reload();
      assertThat(identityUpdates).containsExactly(List.of("dns:*.orders.svc.cluster.local"), List.of());
    }
  }

  @Test
  void loadStartupConfigLoadsPresentFileWarnsWhenMissingAndFailsFastOnInvalidFile() throws IOException {
    Path valid = tempDir.resolve("startup-valid.yml");
    writeAtomic(
      valid,
      """
      zeta:
        transport:
          auth-tokens:
            - "startup-tok"
          tls:
            allowed-client-identities:
              - "cn:app-a"
        worker:
          defaults:
            hot-qps: 40
            cool-after: 3s
          rules:
            - id: hot-prefix
              match: "hot:*"
              hot-qps: 15
              cool-after: 2s
      """
    );
    WorkerProperties.RuleDefaults emptyDefaults = new WorkerProperties.RuleDefaults();
    WorkerConfigReloader.LoadedConfig loaded = WorkerConfigReloader.loadStartupConfig(
      valid,
      WINDOW,
      "orders",
      emptyDefaults,
      List.of()
    );
    assertThat(loaded).isNotNull();
    assertThat(loaded.ruleSet().defaultRule().hotCount()).isEqualTo(40L);
    assertThat(loaded.ruleSet().rules()).hasSize(1);
    assertThat(loaded.authTokens()).containsExactly("startup-tok");
    assertThat(loaded.allowedClientIdentities()).containsExactly("cn:app-a");
    assertThat(loaded.fingerprint()).hasSize(32);

    Path missing = tempDir.resolve("does-not-exist.yml");
    Logger logger = (Logger) LoggerFactory.getLogger(WorkerConfigReloader.class);
    List<String> warnings = new CopyOnWriteArrayList<>();
    AppenderBase<ILoggingEvent> appender = new AppenderBase<>() {
      @Override
      protected void append(ILoggingEvent event) {
        warnings.add(event.getFormattedMessage());
      }
    };
    appender.start();
    logger.addAppender(appender);
    try {
      assertThat(WorkerConfigReloader.loadStartupConfig(missing, WINDOW, "orders", emptyDefaults, List.of())).isNull();
      assertThat(warnings).anyMatch(msg -> msg.contains("does not exist at startup") && msg.contains("orders"));
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }

    Path badYaml = tempDir.resolve("startup-bad.yml");
    writeAtomic(badYaml, "zeta: [unterminated\n");
    assertThatThrownBy(() ->
      WorkerConfigReloader.loadStartupConfig(badYaml, WINDOW, "orders", emptyDefaults, List.of())
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("failed to load rules file");
  }

  @Test
  void credentialOnlyReloadPreservesStartupBaselineAndReportsReloadedTrue() throws IOException {
    WorkerProperties.RuleDefaults baseDefaults = new WorkerProperties.RuleDefaults();
    baseDefaults.setHotQps(250);
    baseDefaults.setCoolAfter(Duration.ofSeconds(5));
    WorkerProperties.RuleSpec baseRule = new WorkerProperties.RuleSpec();
    baseRule.setId("sku");
    baseRule.setMatch("sku:*");
    baseRule.setHotQps(80);
    baseRule.setCoolAfter(Duration.ofSeconds(5));
    List<WorkerProperties.RuleSpec> baseRules = List.of(baseRule);

    RuleSet initial = DetectionSettings.resolveRuleSet(WINDOW, baseDefaults, baseRules);
    RuleResolver resolver = new RuleResolver(initial, 64, new WorkerDetectionMetrics(null), WINDOW, null);
    Path rulesFile = tempDir.resolve("cred-only.yml");
    writeAtomic(
      rulesFile,
      """
      zeta:
        transport:
          auth-tokens:
            - "tok-2"
            - "tok-1"
      """
    );

    List<List<String>> tokenUpdates = new CopyOnWriteArrayList<>();
    List<List<String>> identityUpdates = new CopyOnWriteArrayList<>();
    try (
      WorkerConfigReloader reloader = new WorkerConfigReloader(
        rulesFile,
        WINDOW,
        resolver,
        baseDefaults,
        baseRules,
        tokenUpdates::add,
        List.of("tok-1"),
        identityUpdates::add,
        List.of("cn:app-1"),
        true,
        null
      )
    ) {
      RuleReloader.ReloadResult tokenOnly = reloader.reload();
      assertThat(tokenOnly.reloaded()).isTrue();
      assertThat(tokenOnly.reloads()).isZero();
      assertThat(resolver.ruleSet().defaultRule().hotCount()).isEqualTo(WINDOW.toWindowCount(250));
      assertThat(resolver.ruleCount()).isEqualTo(1);
      assertThat(tokenUpdates).containsExactly(List.of("tok-2", "tok-1"));

      // Re-reading identical credential-only file reports no change.
      assertThat(reloader.reload().reloaded()).isFalse();

      // Identity-only change also reports reloaded=true while keeping baseline rules intact.
      writeAtomic(
        rulesFile,
        """
        zeta:
          transport:
            tls:
              allowed-client-identities:
                - "cn:app-2"
        """
      );
      RuleReloader.ReloadResult identityOnly = reloader.reload();
      assertThat(identityOnly.reloaded()).isTrue();
      assertThat(identityOnly.reloads()).isZero();
      assertThat(identityUpdates).containsExactly(List.of("cn:app-2"));
      assertThat(resolver.ruleCount()).isEqualTo(1);

      // Explicit rules: [] clears baseline rules; omitting rules ({}) restores startup baseline.
      writeAtomic(rulesFile, "zeta:\n  worker:\n    rules: []\n");
      RuleReloader.ReloadResult cleared = reloader.reload();
      assertThat(cleared.reloaded()).isTrue();
      assertThat(cleared.reloads()).isEqualTo(1L);
      assertThat(resolver.ruleCount()).isZero();
      assertThat(resolver.ruleSet().defaultRule().hotCount()).isEqualTo(WINDOW.toWindowCount(250));

      writeAtomic(rulesFile, "{}\n");
      RuleReloader.ReloadResult reverted = reloader.reload();
      assertThat(reverted.reloaded()).isTrue();
      assertThat(reverted.reloads()).isEqualTo(2L);
      assertThat(resolver.ruleCount()).isEqualTo(1);
      assertThat(resolver.ruleSet().defaultRule().hotCount()).isEqualTo(WINDOW.toWindowCount(250));
    }
  }

  @Test
  void seededWatcherCatchesEditMadeBetweenStartupParseAndStart() throws IOException {
    Path rulesFile = tempDir.resolve("seeded-gap.yml");
    writeAtomic(
      rulesFile,
      "zeta:\n  worker:\n    defaults:\n      hot-qps: 100\n      cool-qps: 10\n      cool-for: 2s\n"
    );
    WorkerConfigReloader.LoadedConfig startup = WorkerConfigReloader.loadStartupConfig(
      rulesFile,
      WINDOW,
      "order",
      new WorkerProperties.RuleDefaults(),
      List.of()
    );
    assertThat(startup).isNotNull();
    RuleResolver resolver = new RuleResolver(startup.ruleSet(), 64, new WorkerDetectionMetrics(null), WINDOW, null);

    // Edit the file BEFORE reloader.start() runs — seeded fingerprint must detect the gap immediately.
    writeAtomic(
      rulesFile,
      "zeta:\n  worker:\n    defaults:\n      hot-qps: 300\n      cool-qps: 30\n      cool-for: 2s\n"
    );
    try (
      WorkerConfigReloader reloader = new WorkerConfigReloader(
        rulesFile,
        WINDOW,
        resolver,
        new WorkerProperties.RuleDefaults(),
        List.of(),
        ignored -> {},
        List.of(),
        ignored -> {},
        List.of(),
        true,
        startup.fingerprint()
      )
    ) {
      reloader.start();
      Await.until(() -> resolver.reloadCount() == 1L, Duration.ofSeconds(5));
      assertThat(resolver.ruleSet().defaultRule().hotCount()).isEqualTo(WINDOW.toWindowCount(300));
    }
  }
}
