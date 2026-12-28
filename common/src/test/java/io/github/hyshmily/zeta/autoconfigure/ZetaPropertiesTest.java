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
package io.github.hyshmily.zeta.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.sync.DecisionProperties;
import io.github.hyshmily.zeta.sync.local.CacheSyncProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.util.unit.DataSize;

/**
 * Tests for the Zeta 2.0 configuration properties: defaults, Bean Validation constraints, derived
 * internal limits, cluster activation helpers, and transport TLS/frame bounds.
 */
@ZetaUnitTest
class ZetaPropertiesTest {

  private static ValidatorFactory validatorFactory;
  private static Validator validator;

  @BeforeAll
  static void setUpValidator() {
    validatorFactory = Validation.buildDefaultValidatorFactory();
    validator = validatorFactory.getValidator();
  }

  @AfterAll
  static void closeValidator() {
    validatorFactory.close();
  }

  @Test
  void defaultsPassBeanValidation() {
    assertThat(violationMessages(new ZetaAppProperties())).isEmpty();
    assertThat(violationMessages(new ZetaMonitorProperties())).isEmpty();
    assertThat(violationMessages(new ZetaDetectorProperties())).isEmpty();
    assertThat(violationMessages(new ZetaCacheProperties())).isEmpty();
    assertThat(violationMessages(new ZetaLoadProperties())).isEmpty();
    assertThat(violationMessages(new ZetaReportProperties())).isEmpty();
    assertThat(violationMessages(new ZetaWarmProperties())).isEmpty();
    assertThat(violationMessages(new ZetaCircuitBreakerProperties())).isEmpty();
    assertThat(violationMessages(new ZetaClusterProperties())).isEmpty();
    assertThat(violationMessages(new ZetaExecutorProperties())).isEmpty();
    assertThat(violationMessages(new CacheSyncProperties())).isEmpty();
    assertThat(violationMessages(new DecisionProperties())).isEmpty();
    assertThat(violationMessages(new TransportProperties())).isEmpty();
  }

  @Test
  void detectorAndMonitorAndWarmDefaultsMatchContract() {
    ZetaDetectorProperties detector = new ZetaDetectorProperties();
    assertThat(detector.getTopK()).isEqualTo(100);
    assertThat(detector.getMinCount()).isEqualTo(10);
    assertThat(detector.getInterval()).isEqualTo(Duration.ofMillis(500));
    assertThat(ZetaDetectorProperties.WIDTH).isEqualTo(65_536);
    assertThat(ZetaDetectorProperties.DEPTH).isEqualTo(5);
    assertThat(ZetaDetectorProperties.DECAY).isEqualTo(0.92);
    assertThat(ZetaDetectorProperties.SKETCH_WINDOW_COUNT).isEqualTo(4);
    assertThat(ZetaDetectorProperties.EXPELLED_QUEUE_CAPACITY).isEqualTo(10_000);

    ZetaMonitorProperties monitor = new ZetaMonitorProperties();
    assertThat(monitor.isRedactKeys()).isTrue();

    ZetaWarmProperties warm = new ZetaWarmProperties();
    assertThat(warm.getPrewarm()).isEqualTo(HeatTrigger.OFF);
    assertThat(warm.getKeepWarm()).isEqualTo(HeatTrigger.OFF);
    assertThat(warm.getKeepWarmJitter()).isEqualTo(0.15d);
  }

  @Test
  void keepWarmJitterValidatesFiniteBounds() {
    ZetaWarmProperties zero = new ZetaWarmProperties();
    zero.setKeepWarmJitter(0.0d);
    assertThat(violationPropertyPaths(zero)).isEmpty();

    ZetaWarmProperties max = new ZetaWarmProperties();
    max.setKeepWarmJitter(0.5d);
    assertThat(violationPropertyPaths(max)).isEmpty();

    for (double invalid : new double[] {
      -0.01d,
      0.51d,
      Double.NaN,
      Double.POSITIVE_INFINITY,
      Double.NEGATIVE_INFINITY,
    }) {
      ZetaWarmProperties props = new ZetaWarmProperties();
      props.setKeepWarmJitter(invalid);
      assertThat(violationPropertyPaths(props)).contains("keepWarmJitterValid");
    }
  }

  @Test
  void positiveKnobsRejectZero() {
    ZetaDetectorProperties detector = new ZetaDetectorProperties();
    detector.setTopK(0);
    detector.setInterval(Duration.ZERO);
    assertThat(violationPropertyPaths(detector)).contains("topK", "intervalValid");

    ZetaCacheProperties cache = new ZetaCacheProperties();
    cache.setMaxSize(0);
    assertThat(violationPropertyPaths(cache)).contains("maxSize");

    ZetaReportProperties report = new ZetaReportProperties();
    report.setInterval(Duration.ZERO);
    assertThat(violationPropertyPaths(report)).contains("intervalValid");
  }

  @Test
  void cacheAndLoadDerivedLimitsScaleAndAvoidOverflow() {
    ZetaCacheProperties small = new ZetaCacheProperties();
    small.setMaxSize(500);
    assertThat(small.derivedTombstoneMaxSize()).isEqualTo(10_000);

    ZetaCacheProperties medium = new ZetaCacheProperties();
    medium.setMaxSize(250_000);
    assertThat(medium.derivedTombstoneMaxSize()).isEqualTo(25_000);

    ZetaCacheProperties huge = new ZetaCacheProperties();
    huge.setMaxSize(2_000_000);
    assertThat(huge.derivedTombstoneMaxSize()).isEqualTo(100_000);

    ZetaLoadProperties load = new ZetaLoadProperties();
    assertThat(load.timeoutMillis()).isEqualTo(3_000L);
    assertThat(load.refreshTimeoutMillis()).isEqualTo(5_000L);
    assertThat(load.derivedInFlightTtlMillis()).isEqualTo(5_000L);
    assertThat(small.derivedTombstoneTtlMs(load)).isEqualTo(600_000L);

    load.setTimeout(Duration.ofSeconds(10));
    load.setRefreshTimeout(Duration.ofMinutes(10));
    assertThat(load.derivedInFlightTtlMillis()).isEqualTo(12_000L);
    assertThat(small.derivedTombstoneTtlMs(load)).isEqualTo(1_200_000L);
  }

  @Test
  void circuitBreakerWindowAndExceptionFiltersAreValidated() {
    ZetaCircuitBreakerProperties tooSmall = new ZetaCircuitBreakerProperties();
    tooSmall.setWindow(Duration.ofMillis(5));
    assertThat(violationPropertyPaths(tooSmall)).contains("windowValid");

    ZetaCircuitBreakerProperties tooLarge = new ZetaCircuitBreakerProperties();
    tooLarge.setWindow(Duration.ofMillis(ZetaCircuitBreakerProperties.MAX_WINDOW_MS + 1L));
    assertThat(violationPropertyPaths(tooLarge)).contains("windowValid");

    ZetaCircuitBreakerProperties missing = new ZetaCircuitBreakerProperties();
    missing.setIncludeExceptions(List.of("com.missing.DoesNotExist"));
    assertThat(violationPropertyPaths(missing)).contains("exceptionFiltersValid");

    ZetaCircuitBreakerProperties nonThrowable = new ZetaCircuitBreakerProperties();
    nonThrowable.setExcludeExceptions(List.of("java.lang.String"));
    assertThat(violationPropertyPaths(nonThrowable)).contains("exceptionFiltersValid");

    ZetaCircuitBreakerProperties valid = new ZetaCircuitBreakerProperties();
    valid.setIncludeExceptions(List.of("java.io.IOException"));
    valid.setExcludeExceptions(List.of("java.lang.IllegalArgumentException"));
    assertThat(violationPropertyPaths(valid)).isEmpty();
  }

  @Test
  void ttlEncodabilityBoundsAndDefaultsAreValidated() {
    ZetaCacheProperties defaults = new ZetaCacheProperties();
    assertThat(defaults.getHardTtl()).isEqualTo("5m");
    assertThat(defaults.resolvedHardTtlMs()).isEqualTo(300_000L);

    ZetaCacheProperties permanent = new ZetaCacheProperties();
    permanent.setHardTtl("permanent");
    assertThat(violationMessages(permanent)).isEmpty();
    assertThat(permanent.resolvedHardTtlMs()).isEqualTo(Long.MAX_VALUE);

    ZetaCacheProperties outOfRange = new ZetaCacheProperties();
    outOfRange.setHardTtl("3000000000000ms");
    assertThat(violationPropertyPaths(outOfRange)).contains("hardTtlEncodable");
  }

  @Test
  void clusterConstantsAdaptiveFloorAndActivationHelpersMatchContract() {
    ZetaClusterProperties props = new ZetaClusterProperties();
    assertThat(ZetaClusterProperties.CLOCK_MAX_FORWARD_DRIFT_MS).isEqualTo(60_000L);
    assertThat(ZetaClusterProperties.RING_VIRTUAL_NODES).isEqualTo(500);
    assertThat(ZetaClusterProperties.ADAPTIVE_FLOOR_MAX_MS).isEqualTo(3_000L);
    assertThat(props.heartbeatTimeoutMillis()).isEqualTo(10_000L);
    assertThat(props.adaptiveFloorMillis()).isEqualTo(3_000L);
    props.setHeartbeatTimeout(Duration.ofSeconds(1));
    assertThat(props.adaptiveFloorMillis()).isEqualTo(1_000L);

    MockEnvironment empty = new MockEnvironment();
    assertThat(ZetaClusterProperties.hasWorkers(empty)).isFalse();
    assertThat(ZetaClusterProperties.isClusterDefaultActive(empty)).isFalse();
    assertThat(ZetaClusterProperties.isAnyClusterPlaneActive(empty)).isFalse();

    MockEnvironment withWorkers = new MockEnvironment().withProperty("zeta.workers[0]", "worker-1:9090");
    assertThat(ZetaClusterProperties.hasWorkers(withWorkers)).isTrue();
    assertThat(ZetaClusterProperties.isClusterDefaultActive(withWorkers)).isTrue();
    assertThat(ZetaClusterProperties.isPlaneActive(withWorkers, "zeta.report")).isTrue();
    assertThat(ZetaClusterProperties.isAnyClusterPlaneActive(withWorkers)).isTrue();

    MockEnvironment killSwitch = new MockEnvironment()
      .withProperty("zeta.workers", "worker-1:9090")
      .withProperty("zeta.cluster.enabled", "false");
    assertThat(ZetaClusterProperties.isClusterDefaultActive(killSwitch)).isFalse();
    assertThat(ZetaClusterProperties.isPlaneActive(killSwitch, "zeta.sync")).isFalse();
    assertThat(ZetaClusterProperties.isAnyClusterPlaneActive(killSwitch)).isFalse();

    MockEnvironment singlePlane = new MockEnvironment()
      .withProperty("zeta.workers", "worker-1:9090")
      .withProperty("zeta.cluster.enabled", "false")
      .withProperty("zeta.decision.enabled", "true");
    assertThat(ZetaClusterProperties.isPlaneActive(singlePlane, "zeta.decision")).isTrue();
    assertThat(ZetaClusterProperties.isAnyClusterPlaneActive(singlePlane)).isTrue();

    MockEnvironment workerRole = new MockEnvironment()
      .withProperty("zeta.workers", "worker-1:9090")
      .withProperty("zeta.worker.enabled", "true")
      .withProperty("zeta.report.enabled", "true");
    assertThat(ZetaClusterProperties.isClusterDefaultActive(workerRole)).isFalse();
    assertThat(ZetaClusterProperties.isAnyClusterPlaneActive(workerRole)).isFalse();
  }

  @Test
  void transportPropertiesValidateDataSizeAuthTokensDiscoveryRefreshAndTlsSources() {
    TransportProperties defaults = new TransportProperties();
    assertThat(defaults.getPort()).isEqualTo(TransportProperties.DEFAULT_PORT);
    assertThat(defaults.getMaxFrameSize()).isEqualTo(DataSize.ofMegabytes(8));
    assertThat(defaults.maxFrameBytes()).isEqualTo(8 * 1024 * 1024);
    assertThat(defaults.getDiscoveryRefresh()).isEqualTo(Duration.ofSeconds(30));
    assertThat(defaults.discoveryRefreshMillis()).isEqualTo(30_000L);
    assertThat(defaults.getAuthTokens()).isEmpty();
    assertThat(defaults.primaryAuthToken()).isNull();
    assertThat(defaults.getTls().getBundle()).isEmpty();
    assertThat(defaults.getTls().isReload()).isTrue();
    assertThat(TransportProperties.AUTH_HEADER).isEqualTo("x-zeta-auth");

    TransportProperties tokens = new TransportProperties();
    tokens.setAuthTokens(List.of("  primary  ", "secondary"));
    assertThat(violationPropertyPaths(tokens)).isEmpty();
    assertThat(tokens.primaryAuthToken()).isEqualTo("primary");
    assertThat(TransportProperties.areAuthTokensValid(List.of("a", "b"))).isTrue();
    assertThat(TransportProperties.areAuthTokensValid(List.of("a", " "))).isFalse();
    assertThat(TransportProperties.areAuthTokensValid(null)).isFalse();
    assertThat(TransportProperties.requireNormalizedAuthTokens("p", List.of(" k1 ", "k2"))).containsExactly("k1", "k2");
    assertThatThrownBy(() -> TransportProperties.requireNormalizedAuthTokens("p", List.of(" ")))
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("p must not be null or contain blank entries");

    TransportProperties blankToken = new TransportProperties();
    blankToken.setAuthTokens(List.of("ok", "   "));
    assertThat(violationPropertyPaths(blankToken)).contains("authTokensValid");

    TransportProperties nullToken = new TransportProperties();
    nullToken.setAuthTokens(Arrays.asList("ok", null));
    assertThat(violationPropertyPaths(nullToken)).contains("authTokensValid");

    TransportProperties nullTokenList = new TransportProperties();
    nullTokenList.setAuthTokens(null);
    assertThat(violationPropertyPaths(nullTokenList)).contains("authTokensValid");

    TransportProperties badRefresh = new TransportProperties();
    badRefresh.setDiscoveryRefresh(Duration.ZERO);
    assertThat(violationPropertyPaths(badRefresh)).contains("discoveryRefreshValid");

    TransportProperties tooSmall = new TransportProperties();
    tooSmall.setMaxFrameSize(DataSize.ofBytes(512));
    assertThat(violationPropertyPaths(tooSmall)).contains("maxFrameSizeValid");

    TransportProperties tooLarge = new TransportProperties();
    tooLarge.setMaxFrameSize(DataSize.ofBytes(WireFrame.MAX_FRAME_BYTES + 1L));
    assertThat(violationPropertyPaths(tooLarge)).contains("maxFrameSizeValid");

    TransportProperties halfTls = new TransportProperties();
    halfTls.getTls().setEnabled(true);
    halfTls.getTls().setCertChain("/etc/tls/cert.pem");
    assertThat(violationPropertyPaths(halfTls)).contains("tls.keyPairConsistent");

    halfTls.getTls().setPrivateKey("/etc/tls/key.pem");
    assertThat(violationPropertyPaths(halfTls)).isEmpty();

    TransportProperties bundleOnly = new TransportProperties();
    bundleOnly.getTls().setEnabled(true);
    bundleOnly.getTls().setBundle("zeta-tls");
    assertThat(violationPropertyPaths(bundleOnly)).isEmpty();

    bundleOnly.getTls().setTrustCert("/etc/tls/ca.pem");
    assertThat(violationPropertyPaths(bundleOnly)).contains("tls.tlsSourceExclusive");

    TransportProperties bundleAndCert = new TransportProperties();
    bundleAndCert.getTls().setBundle("zeta-tls");
    bundleAndCert.getTls().setCertChain("/etc/tls/cert.pem");
    bundleAndCert.getTls().setPrivateKey("/etc/tls/key.pem");
    assertThat(violationPropertyPaths(bundleAndCert)).contains("tls.tlsSourceExclusive");

    TransportProperties identities = new TransportProperties();
    identities
      .getTls()
      .setAllowedClientIdentities(
        List.of(
          "  dns:*.orders.svc.cluster.local  ",
          "DNS:api.orders.svc.cluster.local",
          "uri:spiffe://cluster.local/ns/orders/sa/app",
          "CN:zeta-test-app",
          "*.legacy.internal",
          "10.0.0.1",
          "app@example.com"
        )
      );
    assertThat(violationPropertyPaths(identities)).isEmpty();
    assertThat(
      TransportProperties.requireNormalizedClientIdentities("p", identities.getTls().getAllowedClientIdentities())
    ).containsExactly(
      "dns:*.orders.svc.cluster.local",
      "DNS:api.orders.svc.cluster.local",
      "uri:spiffe://cluster.local/ns/orders/sa/app",
      "CN:zeta-test-app",
      "*.legacy.internal",
      "10.0.0.1",
      "app@example.com"
    );

    for (String invalid : new String[] {
      "",
      "   ",
      "dns:",
      "dns:   ",
      "uri:",
      "cn:",
      "*",
      "*.",
      "*.a.",
      "*..a",
      "*.*.example.com",
      "foo*.example.com",
      "dns:*",
      "dns:foo*.example.com",
      "uri:*",
      "uri:spiffe://cluster.local/*",
      "cn:*",
      "cn:app-*",
    }) {
      TransportProperties bad = new TransportProperties();
      bad.getTls().setAllowedClientIdentities(List.of(invalid));
      assertThat(violationPropertyPaths(bad)).as("identity=%s", invalid).contains("tls.allowedClientIdentitiesValid");
      assertThat(TransportProperties.areAllowedClientIdentitiesValid(List.of(invalid))).isFalse();
    }

    assertThat(TransportProperties.areAllowedClientIdentitiesValid(null)).isFalse();
    assertThat(TransportProperties.areAllowedClientIdentitiesValid(Arrays.asList("cn:ok", null))).isFalse();
    assertThatThrownBy(() -> TransportProperties.requireNormalizedClientIdentities("p", List.of("uri:*")))
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("p must not be null, contain blank entries, or use invalid identity patterns");
  }

  @Test
  void effectiveRefreshConcurrencyClampsAndExecutorRejectsCoreAboveMax() {
    ZetaLoadProperties load = new ZetaLoadProperties();
    assertThat(load.effectiveRefreshConcurrency(16)).isEqualTo(8);
    load.setRefreshConcurrency(64);
    assertThat(load.effectiveRefreshConcurrency(16)).isEqualTo(16);
    load.setRefreshConcurrency(0);
    assertThat(load.effectiveRefreshConcurrency(10)).isEqualTo(5);

    ZetaExecutorProperties executors = new ZetaExecutorProperties();
    executors.setCorePoolSize(64);
    executors.setMaxPoolSize(32);
    assertThat(violationMessages(executors)).contains(
      "zeta.executors.max-pool-size must be >= zeta.executors.core-pool-size"
    );
  }

  private static <T> Set<String> violationMessages(T properties) {
    return validator.validate(properties).stream().map(ConstraintViolation::getMessage).collect(Collectors.toSet());
  }

  private static <T> Set<String> violationPropertyPaths(T properties) {
    return validator
      .validate(properties)
      .stream()
      .map(violation -> violation.getPropertyPath().toString())
      .collect(Collectors.toSet());
  }
}
