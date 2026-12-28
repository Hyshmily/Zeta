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
 * {@code discovery://<serviceId>[?port-meta=<key>&default-port=<port>]}, maps each instance's host
 * and metadata gRPC port (falling back to {@code defaultPort}) to a sorted, deduplicated
 * {@link WorkerEndpoint} list, and relays push change notifications to subscribers.
 *
 * <p>A lookup failure returns an empty list rather than throwing so callers keep live streams
 * untouched during transient registry outages.
 */
@Internal
@Slf4j
public final class DiscoveryClientWorkerDiscovery implements WorkerDiscovery {

  /** Default instance metadata key carrying a Worker's gRPC stream port. */
  public static final String DEFAULT_PORT_META = "zeta.grpc.port";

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
  private final String portMetaKey;
  private final String serviceId;
  private final int defaultPort;

  /**
   * Parses {@code discovery://<serviceId>[?port-meta=<key>&default-port=<port>]} and binds it to
   * {@code client}, using {@link #DEFAULT_PORT} when {@code ?default-port=} is omitted.
   *
   * @param rawUri the discovery URI
   * @param client the Spring Cloud discovery client
   * @return the configured discovery bridge
   * @throws IllegalArgumentException when the URI is malformed or carries unsupported parameters
   */
  public static DiscoveryClientWorkerDiscovery fromUri(String rawUri, DiscoveryClient client) {
    return fromUri(rawUri, client, DEFAULT_PORT);
  }

  /**
   * Parses {@code discovery://<serviceId>[?port-meta=<key>&default-port=<port>]} and binds it to
   * {@code client}, falling back to {@code fallbackPort} when {@code ?default-port=} is omitted.
   */
  public static DiscoveryClientWorkerDiscovery fromUri(String rawUri, DiscoveryClient client, int fallbackPort) {
    Objects.requireNonNull(client, "client must not be null");
    String trimmed = rawUri == null ? "" : rawUri.trim();
    URI parsed;
    try {
      parsed = URI.create(trimmed);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid discovery:// Worker URI: " + rawUri, e);
    }
    if (
      !"discovery".equalsIgnoreCase(parsed.getScheme()) ||
      !trimmed.regionMatches(true, 0, URI_SCHEME, 0, URI_SCHEME.length())
    ) {
      throw new IllegalArgumentException("Worker discovery URI must start with discovery://, got: " + rawUri);
    }
    if (parsed.getUserInfo() != null) {
      throw new IllegalArgumentException("Worker discovery URI must not contain user info, got: " + rawUri);
    }
    if (parsed.getFragment() != null) {
      throw new IllegalArgumentException("Worker discovery URI must not contain a fragment, got: " + rawUri);
    }
    String host = parsed.getHost();
    if (host == null || host.isBlank()) {
      throw new IllegalArgumentException("Worker discovery URI must specify a serviceId, got: " + rawUri);
    }
    if (parsed.getPort() != -1) {
      throw new IllegalArgumentException("Worker discovery URI must not specify a numeric port, got: " + rawUri);
    }
    String path = parsed.getRawPath();
    if (path != null && !path.isEmpty() && !"/".equals(path)) {
      throw new IllegalArgumentException("Worker discovery URI must not contain a path, got: " + rawUri);
    }
    QueryOptions options = parseQuery(parsed.getRawQuery(), rawUri, fallbackPort);
    return new DiscoveryClientWorkerDiscovery(host, options.portMetaKey(), options.defaultPort(), client);
  }

  /**
   * Creates a discovery bridge querying {@code serviceId} through {@code client}.
   *
   * @param serviceId   registry service id
   * @param portMetaKey metadata key holding the Worker gRPC port
   * @param defaultPort fallback port when {@code portMetaKey} is absent or blank, in {@code [1, 65535]}
   * @param client      Spring Cloud discovery client
   */
  public DiscoveryClientWorkerDiscovery(String serviceId, String portMetaKey, int defaultPort, DiscoveryClient client) {
    if (serviceId == null || serviceId.isBlank()) {
      throw new IllegalArgumentException("serviceId must not be blank");
    }
    if (portMetaKey == null || portMetaKey.isBlank()) {
      throw new IllegalArgumentException("portMetaKey must not be blank");
    }
    if (defaultPort < 1 || defaultPort > 65_535) {
      throw new IllegalArgumentException("defaultPort must be in [1, 65535], got: " + defaultPort);
    }
    this.client = Objects.requireNonNull(client, "client must not be null");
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
          if (instance == null) {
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

  private int resolvePort(ServiceInstance instance) {
    Map<String, String> metadata = instance.getMetadata();
    String rawPort = metadata == null ? null : metadata.get(portMetaKey);
    if (rawPort == null || rawPort.isBlank()) {
      return defaultPort;
    }
    try {
      int port = Integer.parseInt(rawPort.trim());
      if (port >= 1 && port <= 65_535) {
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
      return new QueryOptions(DEFAULT_PORT_META, fallbackPort);
    }
    String portMetaKey = null;
    int defaultPort = -1;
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
        case "port-meta" -> {
          if (portMetaKey != null) {
            throw new IllegalArgumentException("Duplicate port-meta parameter in Worker discovery URI: " + uri);
          }
          if (value.isBlank()) {
            throw new IllegalArgumentException("port-meta must not be blank in Worker discovery URI: " + uri);
          }
          portMetaKey = value.trim();
        }
        case "default-port" -> {
          if (defaultPort != -1) {
            throw new IllegalArgumentException("Duplicate default-port parameter in Worker discovery URI: " + uri);
          }
          defaultPort = parsePortValue(value.trim(), uri);
        }
        default -> throw new IllegalArgumentException(
          "Worker discovery URI only supports port-meta and default-port, got: " + uri
        );
      }
    }
    return new QueryOptions(
      portMetaKey == null ? DEFAULT_PORT_META : portMetaKey,
      defaultPort == -1 ? fallbackPort : defaultPort
    );
  }

  private static int parsePortValue(String value, String uri) {
    try {
      int port = Integer.parseInt(value);
      if (port >= 1 && port <= 65_535) {
        return port;
      }
    } catch (NumberFormatException ignored) {
      // Handled by the shared range error below.
    }
    throw new IllegalArgumentException("default-port must be in [1, 65535] in Worker discovery URI: " + uri);
  }

  private record QueryOptions(String portMetaKey, int defaultPort) {}
}
