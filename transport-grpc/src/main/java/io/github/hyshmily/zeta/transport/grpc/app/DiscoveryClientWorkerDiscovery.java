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
package io.github.hyshmily.zeta.transport.grpc.app;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.util.Internal;
import java.net.URI;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;

/**
 * Worker discovery backed by Spring Cloud {@link DiscoveryClient}: parses
 * {@code discovery://<serviceId>[?port-meta=<key>&default-port=<port>&group=<name>&group-meta=<key>]},
 * filters instances by Worker pool group, maps each match to a sorted deduplicated
 * {@link WorkerEndpoint} list, and relays push change notifications to subscribers.
 *
 * <p>When {@code group} is {@value ZetaAppProperties#DEFAULT_GROUP}, instances with missing, blank,
 * or {@code "default"} metadata match. Any non-default group requires an exact trimmed metadata
 * match. Lookup failures return an empty list so callers keep live streams during outages.
 */
@Internal
@Slf4j
public final class DiscoveryClientWorkerDiscovery implements WorkerDiscovery {

  /** Default instance metadata key carrying a Worker's gRPC stream port. */
  public static final String DEFAULT_PORT_META = "zeta.grpc.port";

  /** Default instance metadata key carrying a Worker's pool group. */
  public static final String DEFAULT_GROUP_META = "zeta.group";

  /** Default gRPC stream port when metadata omits {@link #DEFAULT_PORT_META}. */
  public static final int DEFAULT_PORT = TransportProperties.DEFAULT_PORT;

  /** Prefix identifying Spring Cloud discovery URIs in {@code zeta.workers}. */
  static final String URI_SCHEME = "discovery://";

  private static final Comparator<WorkerEndpoint> ENDPOINT_ORDER = Comparator.comparing(
    WorkerEndpoint::host
  ).thenComparingInt(WorkerEndpoint::port);

  private final CopyOnWriteArrayList<Runnable> listeners = new CopyOnWriteArrayList<>();
  private final AtomicBoolean badPortWarned = new AtomicBoolean();
  private final AtomicBoolean failureLogged = new AtomicBoolean();
  private final DiscoveryClient client;
  private final String groupMetaKey;
  private final String portMetaKey;
  private final String serviceId;
  private final int defaultPort;
  private final String group;

  /** Parses {@code discovery://...} using {@link #DEFAULT_PORT} and no external group constraint. */
  public static DiscoveryClientWorkerDiscovery fromUri(String rawUri, DiscoveryClient client) {
    return fromUri(rawUri, client, DEFAULT_PORT, null);
  }

  /** Parses {@code discovery://...} using {@code fallbackPort} and no external group constraint. */
  public static DiscoveryClientWorkerDiscovery fromUri(String rawUri, DiscoveryClient client, int fallbackPort) {
    return fromUri(rawUri, client, fallbackPort, null);
  }

  /**
   * Parses {@code discovery://...} with {@code fallbackPort} and optional {@code configuredGroup}.
   * Fails fast if both {@code configuredGroup} and {@code ?group=} are present with different values.
   */
  public static DiscoveryClientWorkerDiscovery fromUri(
    String rawUri,
    DiscoveryClient client,
    int fallbackPort,
    @Nullable String configuredGroup
  ) {
    Objects.requireNonNull(client, "client must not be null");
    String normalizedConfigured =
      configuredGroup == null ? null : WorkerUri.requireGroup(configuredGroup, "zeta.group");
    URI parsed = WorkerUri.parseServiceUri(rawUri, "discovery", URI_SCHEME, "discovery");
    QueryOptions options = parseQuery(parsed.getRawQuery(), rawUri, fallbackPort);
    String effectiveGroup;
    if (normalizedConfigured == null) {
      effectiveGroup = options.group() != null ? options.group() : ZetaAppProperties.DEFAULT_GROUP;
    } else if (options.group() != null && !options.group().equals(normalizedConfigured)) {
      throw new IllegalArgumentException(
        "Worker discovery URI group '" +
          options.group() +
          "' conflicts with zeta.group '" +
          normalizedConfigured +
          "': " +
          rawUri
      );
    } else {
      effectiveGroup = normalizedConfigured;
    }
    return new DiscoveryClientWorkerDiscovery(
      parsed.getHost(),
      options.portMetaKey(),
      options.defaultPort(),
      effectiveGroup,
      options.groupMetaKey(),
      client
    );
  }

  /**
   * Creates a discovery bridge filtering instances against {@link ZetaAppProperties#DEFAULT_GROUP}
   * and {@link #DEFAULT_GROUP_META}.
   */
  public DiscoveryClientWorkerDiscovery(String serviceId, String portMetaKey, int defaultPort, DiscoveryClient client) {
    this(serviceId, portMetaKey, defaultPort, ZetaAppProperties.DEFAULT_GROUP, DEFAULT_GROUP_META, client);
  }

  /**
   * Creates a discovery bridge querying {@code serviceId} through {@code client} and filtering
   * instances by {@code group} and {@code groupMetaKey}.
   */
  public DiscoveryClientWorkerDiscovery(
    String serviceId,
    String portMetaKey,
    int defaultPort,
    String group,
    String groupMetaKey,
    DiscoveryClient client
  ) {
    if (serviceId == null || serviceId.isBlank()) {
      throw new IllegalArgumentException("serviceId must not be blank");
    }
    if (portMetaKey == null || portMetaKey.isBlank()) {
      throw new IllegalArgumentException("portMetaKey must not be blank");
    }
    if (groupMetaKey == null || groupMetaKey.isBlank()) {
      throw new IllegalArgumentException("groupMetaKey must not be blank");
    }
    WorkerUri.requirePort(defaultPort, "defaultPort");
    this.group = WorkerUri.requireGroup(group, "group");
    this.client = Objects.requireNonNull(client, "client must not be null");
    this.groupMetaKey = groupMetaKey.trim();
    this.portMetaKey = portMetaKey.trim();
    this.serviceId = serviceId.trim();
    this.defaultPort = defaultPort;
  }

  @Override
  public List<WorkerEndpoint> resolve() {
    Set<WorkerEndpoint> unique = new TreeSet<>(ENDPOINT_ORDER);
    boolean sawBadPort = false;
    try {
      List<ServiceInstance> instances = client.getInstances(serviceId);
      if (instances != null) {
        for (ServiceInstance instance : instances) {
          if (instance == null || !matchesGroup(instance)) {
            continue;
          }
          String host = instance.getHost();
          if (host == null || host.isBlank()) {
            continue;
          }
          int port = resolvePort(instance);
          if (port <= 0) {
            sawBadPort = true;
            continue;
          }
          unique.add(new WorkerEndpoint(host.trim(), port));
        }
      }
    } catch (RuntimeException e) {
      // One WARN per outage; subsequent failures stay at DEBUG until a lookup succeeds.
      if (failureLogged.compareAndSet(false, true)) {
        log.warn("Worker DiscoveryClient lookup for {} failed; keeping live streams", serviceId, e);
      } else {
        log.debug("Worker DiscoveryClient lookup for {} still failing", serviceId, e);
      }
      return List.of();
    }
    failureLogged.set(false);
    if (!sawBadPort) {
      badPortWarned.set(false);
    }
    return List.copyOf(unique);
  }

  @Override
  public AutoCloseable subscribe(Runnable onChange) {
    Objects.requireNonNull(onChange, "onChange must not be null");
    listeners.add(onChange);
    return () -> listeners.remove(onChange);
  }

  /** Notifies all registered subscribers that discovery state may have changed. */
  void notifyChanged() {
    for (Runnable listener : listeners) {
      try {
        listener.run();
      } catch (RuntimeException e) {
        log.warn("DiscoveryClient change listener failed for service {}", serviceId, e);
      }
    }
  }

  private boolean matchesGroup(ServiceInstance instance) {
    Map<String, String> metadata = instance.getMetadata();
    String rawGroup = metadata == null ? null : metadata.get(groupMetaKey);
    String instanceGroup = rawGroup == null ? "" : rawGroup.trim();
    if (ZetaAppProperties.DEFAULT_GROUP.equals(group)) {
      return instanceGroup.isEmpty() || ZetaAppProperties.DEFAULT_GROUP.equals(instanceGroup);
    }
    return group.equals(instanceGroup);
  }

  private int resolvePort(ServiceInstance instance) {
    Map<String, String> metadata = instance.getMetadata();
    String rawPort = metadata == null ? null : metadata.get(portMetaKey);
    if (rawPort == null || rawPort.isBlank()) {
      return defaultPort;
    }
    try {
      int port = Integer.parseInt(rawPort.trim());
      if (port >= WorkerUri.MIN_PORT && port <= WorkerUri.MAX_PORT) {
        return port;
      }
    } catch (NumberFormatException ignored) {
      // Reported by warnBadPort below.
    }
    warnBadPort(instance.getHost(), rawPort);
    return -1;
  }

  private void warnBadPort(String host, String rawPort) {
    if (badPortWarned.compareAndSet(false, true)) {
      log.warn(
        "Skipping Worker instance {} for service {}: invalid metadata {}='{}'",
        host,
        serviceId,
        portMetaKey,
        rawPort
      );
    } else {
      log.debug(
        "Skipping Worker instance {} for service {}: invalid metadata {}='{}'",
        host,
        serviceId,
        portMetaKey,
        rawPort
      );
    }
  }

  private static QueryOptions parseQuery(@Nullable String rawQuery, String uri, int fallbackPort) {
    if (rawQuery == null || rawQuery.isEmpty()) {
      return new QueryOptions(DEFAULT_PORT_META, fallbackPort, null, DEFAULT_GROUP_META);
    }
    String groupMetaKey = null;
    String portMetaKey = null;
    int defaultPort = -1;
    String group = null;
    for (String param : rawQuery.split("&")) {
      if (param.isEmpty()) {
        continue;
      }
      int eq = param.indexOf('=');
      if (eq <= 0 || eq == param.length() - 1) {
        throw new IllegalArgumentException("Invalid query parameter in Worker discovery URI: " + uri);
      }
      String key = param.substring(0, eq);
      String value = param.substring(eq + 1);
      switch (key) {
        case "port-meta" -> portMetaKey = WorkerUri.requireUniqueQueryValue(
          portMetaKey,
          "port-meta",
          value,
          "discovery",
          uri
        );
        case "default-port" -> {
          if (defaultPort != -1) {
            throw new IllegalArgumentException("Duplicate default-port parameter in Worker discovery URI: " + uri);
          }
          defaultPort = WorkerUri.parsePort(value.trim(), "default-port", uri);
        }
        case "group" -> {
          String unique = WorkerUri.requireUniqueQueryValue(group, "group", value, "discovery", uri);
          group = WorkerUri.requireGroup(unique, "group");
        }
        case "group-meta" -> groupMetaKey = WorkerUri.requireUniqueQueryValue(
          groupMetaKey,
          "group-meta",
          value,
          "discovery",
          uri
        );
        default -> throw new IllegalArgumentException(
          "Worker discovery URI only supports port-meta, default-port, group, and group-meta, got: " + uri
        );
      }
    }
    return new QueryOptions(
      portMetaKey == null ? DEFAULT_PORT_META : portMetaKey,
      defaultPort == -1 ? fallbackPort : defaultPort,
      group,
      groupMetaKey == null ? DEFAULT_GROUP_META : groupMetaKey
    );
  }

  private record QueryOptions(String portMetaKey, int defaultPort, @Nullable String group, String groupMetaKey) {}
}
