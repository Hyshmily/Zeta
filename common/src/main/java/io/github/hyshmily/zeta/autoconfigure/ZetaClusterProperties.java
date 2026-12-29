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

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.github.hyshmily.zeta.policy.SubscriptionMode;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.util.Internal;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;
import lombok.Getter;
import lombok.Setter;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;
import org.springframework.validation.annotation.Validated;

/**
 * Cluster identity and Worker-liveness configuration bound from the {@code zeta.cluster} prefix.
 *
 * <p>When {@link #enabled} is unset, cluster mode activates automatically whenever
 * {@code zeta.workers} is non-empty or a {@link WorkerDiscovery} bean is registered (unless
 * {@code zeta.worker.enabled=true}). Adaptive Jacobson/Karels RTO is always active with floor
 * {@code min(ADAPTIVE_FLOOR_MAX_MS, heartbeatTimeout)}.
 */
@Internal
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.cluster")
public class ZetaClusterProperties {

  /** Maximum forward distance a peer stamp may lead local physical time before floor clamping. */
  public static final long CLOCK_MAX_FORWARD_DRIFT_MS = 60_000L;

  /** Virtual nodes per physical Worker shard on the consistent-hash ring. */
  public static final int RING_VIRTUAL_NODES = 500;

  /** Upper bound for the adaptive heartbeat RTO floor. */
  public static final long ADAPTIVE_FLOOR_MAX_MS = 3_000L;

  private static final String WORKER_ENABLED_KEY = "zeta.worker.enabled";
  private static final String CLUSTER_ENABLED_KEY = "zeta.cluster.enabled";
  private static final String WORKERS_KEY = "zeta.workers";
  private static final String WORKERS_FIRST_KEY = "zeta.workers[0]";

  /**
   * Cluster activation override. {@code null} activates automatically iff {@code zeta.workers} is
   * non-empty; {@code false} forces local-only mode; {@code true} forces cluster activation.
   */
  private @Nullable Boolean enabled;

  /** Explicit instance ID for message origins and node-id derivation; empty auto-generates one. */
  private String instanceId = "";

  /** Explicit 10-bit dataVersion node id ({@code 0..1023}); {@code null} derives it from instance id. */
  @Min(0)
  @Max(1023)
  private @Nullable Integer nodeId;

  /** Heartbeat timeout ceiling and warm-up window for Worker liveness detection. */
  @NotNull
  private Duration heartbeatTimeout = Duration.ofSeconds(10);

  /** Minimum alive Workers for cluster health; {@code 0} derives {@code ceil(N / 3)}. */
  @Min(0)
  private int minAliveWorkers;

  /** Downlink prefix subscription scoping mode ({@code AUTO}, {@code STRICT}, or {@code ALL}). */
  @NotNull
  private SubscriptionMode subscriptionMode = SubscriptionMode.AUTO;

  /** Explicit literal downlink key prefixes (or bare {@code "*"}) subscribed in addition to declared patterns. */
  @NotNull
  private List<String> subscriptions = new ArrayList<>();

  /** Maximum literal entries accepted in {@link #subscriptions}; mirrors the wire subscribe limit. */
  public static final int MAX_SUBSCRIPTIONS = 4096;

  /** Returns the configured heartbeat timeout in milliseconds. */
  public long heartbeatTimeoutMillis() {
    return heartbeatTimeout != null ? heartbeatTimeout.toMillis() : 10_000L;
  }

  /** Returns the adaptive RTO floor in milliseconds: {@code min(3s, heartbeatTimeout)}. */
  public long adaptiveFloorMillis() {
    return Math.min(ADAPTIVE_FLOOR_MAX_MS, heartbeatTimeoutMillis());
  }

  /** Validates that the heartbeat timeout is at least one millisecond. */
  @JsonIgnore
  @AssertTrue(message = "zeta.cluster.heartbeat-timeout must be >= 1ms")
  public boolean isHeartbeatTimeoutValid() {
    if (heartbeatTimeout == null) {
      return false;
    }
    try {
      return heartbeatTimeout.toMillis() >= 1L;
    } catch (ArithmeticException e) {
      return false;
    }
  }

  /** Validates that {@link #subscriptions} holds only non-blank literal prefixes or bare {@code "*"}. */
  @JsonIgnore
  @AssertTrue(
    message = "zeta.cluster.subscriptions entries must be non-blank literal prefixes or bare '*' (max 4096 entries); do not use '*' inside a prefix (use 'orders:' instead of 'orders:*')"
  )
  public boolean isSubscriptionsValid() {
    if (subscriptions == null || subscriptions.size() > MAX_SUBSCRIPTIONS) {
      return false;
    }
    for (String entry : subscriptions) {
      if (!PrefixSubscription.isValidEntry(entry)) {
        return false;
      }
    }
    return true;
  }

  /** Returns whether {@code zeta.workers} (or {@code zeta.workers[0]}) is configured and non-blank. */
  public static boolean hasWorkers(Environment env) {
    return StringUtils.hasText(env.getProperty(WORKERS_KEY)) || StringUtils.hasText(env.getProperty(WORKERS_FIRST_KEY));
  }

  /**
   * Returns whether {@code zeta.workers} is configured or a {@link WorkerDiscovery} bean definition
   * is registered in the condition context's bean factory.
   */
  public static boolean hasWorkerDiscovery(ConditionContext context) {
    if (hasWorkers(context.getEnvironment())) {
      return true;
    }
    ConfigurableListableBeanFactory beanFactory = context.getBeanFactory();
    return beanFactory != null && beanFactory.getBeanNamesForType(WorkerDiscovery.class, false, false).length > 0;
  }

  /**
   * Returns whether cluster mode is active by default: {@code false} on a Worker process, else
   * explicit {@code zeta.cluster.enabled}, else {@link #hasWorkers(Environment)}.
   */
  public static boolean isClusterDefaultActive(Environment env) {
    return isClusterDefaultActive(env, () -> hasWorkers(env));
  }

  /**
   * Returns whether cluster mode is active by default: {@code false} on a Worker process, else
   * explicit {@code zeta.cluster.enabled}, else {@link #hasWorkerDiscovery(ConditionContext)}.
   */
  public static boolean isClusterDefaultActive(ConditionContext context) {
    return isClusterDefaultActive(context.getEnvironment(), () -> hasWorkerDiscovery(context));
  }

  /**
   * Returns whether the plane under {@code planePrefix} is active: explicit
   * {@code <planePrefix>.enabled} when non-blank, else {@link #isClusterDefaultActive(Environment)}.
   */
  public static boolean isPlaneActive(Environment env, String planePrefix) {
    return isPlaneActive(env, planePrefix, () -> hasWorkers(env));
  }

  /**
   * Returns whether the plane under {@code planePrefix} is active: explicit
   * {@code <planePrefix>.enabled} when non-blank, else
   * {@link #isClusterDefaultActive(ConditionContext)}.
   */
  public static boolean isPlaneActive(ConditionContext context, String planePrefix) {
    return isPlaneActive(context.getEnvironment(), planePrefix, () -> hasWorkerDiscovery(context));
  }

  /** Returns whether at least one App cluster plane (report, sync, or decision) is active. */
  public static boolean isAnyClusterPlaneActive(Environment env) {
    return isAnyClusterPlaneActive(env, () -> hasWorkers(env));
  }

  /** Returns whether at least one App cluster plane (report, sync, or decision) is active. */
  public static boolean isAnyClusterPlaneActive(ConditionContext context) {
    return isAnyClusterPlaneActive(context.getEnvironment(), () -> hasWorkerDiscovery(context));
  }

  private static boolean isClusterDefaultActive(Environment env, BooleanSupplier hasDiscovery) {
    if (isWorkerEnabled(env)) {
      return false;
    }
    Boolean explicit = explicitBoolean(env, CLUSTER_ENABLED_KEY);
    return explicit != null ? explicit : hasDiscovery.getAsBoolean();
  }

  private static boolean isPlaneActive(Environment env, String planePrefix, BooleanSupplier hasDiscovery) {
    if (isWorkerEnabled(env)) {
      return false;
    }
    Boolean explicit = explicitBoolean(env, planePrefix + ".enabled");
    return explicit != null ? explicit : isClusterDefaultActive(env, hasDiscovery);
  }

  private static boolean isAnyClusterPlaneActive(Environment env, BooleanSupplier hasDiscovery) {
    if (isWorkerEnabled(env)) {
      return false;
    }
    Boolean report = explicitBoolean(env, "zeta.report.enabled");
    Boolean sync = explicitBoolean(env, "zeta.sync.enabled");
    Boolean decision = explicitBoolean(env, "zeta.decision.enabled");
    if (Boolean.TRUE.equals(report) || Boolean.TRUE.equals(sync) || Boolean.TRUE.equals(decision)) {
      return true;
    }
    if (report != null && sync != null && decision != null) {
      return false;
    }
    return isClusterDefaultActive(env, hasDiscovery);
  }

  private static @Nullable Boolean explicitBoolean(Environment env, String key) {
    String value = env.getProperty(key);
    return StringUtils.hasText(value) ? Boolean.parseBoolean(value.trim()) : null;
  }

  private static boolean isWorkerEnabled(Environment env) {
    return Boolean.TRUE.equals(explicitBoolean(env, WORKER_ENABLED_KEY));
  }
}
