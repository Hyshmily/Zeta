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

import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import java.net.URI;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;

/** Shared URI, query, port, ordering, and pool-group helpers for Worker discovery implementations. */
final class WorkerUri {

  static final int MIN_PORT = 1;
  static final int MAX_PORT = 65_535;
  static final Pattern GROUP_PATTERN = Pattern.compile("^[A-Za-z0-9_-]+$");
  static final Comparator<WorkerEndpoint> ENDPOINT_ORDER = Comparator.comparing(WorkerEndpoint::host).thenComparingInt(
    WorkerEndpoint::port
  );

  private WorkerUri() {}

  /** Parses a schemed discovery URI carrying a host name and optional query string only. */
  static URI parseServiceUri(@Nullable String rawUri, String scheme, String prefix, String label) {
    String trimmed = rawUri == null ? "" : rawUri.trim();
    URI parsed;
    try {
      parsed = URI.create(trimmed);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid " + prefix + " Worker URI: " + rawUri, e);
    }
    if (!scheme.equalsIgnoreCase(parsed.getScheme()) || !trimmed.regionMatches(true, 0, prefix, 0, prefix.length())) {
      throw new IllegalArgumentException("Worker " + label + " URI must start with " + prefix + ", got: " + rawUri);
    }
    if (parsed.getUserInfo() != null) {
      throw new IllegalArgumentException("Worker " + label + " URI must not contain user info, got: " + rawUri);
    }
    if (parsed.getFragment() != null) {
      throw new IllegalArgumentException("Worker " + label + " URI must not contain a fragment, got: " + rawUri);
    }
    String host = parsed.getHost();
    if (host == null || host.isBlank()) {
      throw new IllegalArgumentException("Worker " + label + " URI must specify a service name, got: " + rawUri);
    }
    if (parsed.getPort() != -1) {
      throw new IllegalArgumentException("Worker " + label + " URI must not specify a numeric port, got: " + rawUri);
    }
    String path = parsed.getRawPath();
    if (path != null && !path.isEmpty() && !"/".equals(path)) {
      throw new IllegalArgumentException("Worker " + label + " URI must not contain a path, got: " + rawUri);
    }
    return parsed;
  }

  /** Parses and bounds-checks a TCP port string into {@code [1, 65535]}. */
  static int parsePort(String rawPort, String label, @Nullable String context) {
    try {
      int port = Integer.parseInt(rawPort);
      if (port >= MIN_PORT && port <= MAX_PORT) {
        return port;
      }
    } catch (NumberFormatException ignored) {
      // Reported by the shared error below.
    }
    throw new IllegalArgumentException(label + " must be in [1, 65535], got: " + context);
  }

  /** Checks that {@code port} lies in {@code [1, 65535]}. */
  static int requirePort(int port, String name) {
    if (port < MIN_PORT || port > MAX_PORT) {
      throw new IllegalArgumentException(name + " must be in [1, 65535], got: " + port);
    }
    return port;
  }

  /** Validates and trims a Worker pool group name against {@code ^[A-Za-z0-9_-]+$}. */
  static String requireGroup(@Nullable String rawGroup, String label) {
    String trimmed = rawGroup == null ? "" : rawGroup.trim();
    if (!GROUP_PATTERN.matcher(trimmed).matches()) {
      throw new IllegalArgumentException(label + " must match ^[A-Za-z0-9_-]+$, got: " + rawGroup);
    }
    return trimmed;
  }

  /** Parses unique non-blank {@code key=value} query parameters, rejecting unknown or duplicate keys. */
  static Map<String, String> parseQueryParams(
    @Nullable String rawQuery,
    String label,
    String uri,
    Set<String> allowedKeys
  ) {
    if (rawQuery == null || rawQuery.isEmpty()) {
      return Map.of();
    }
    Map<String, String> params = new HashMap<>(4);
    for (String param : rawQuery.split("&")) {
      if (param.isEmpty()) {
        continue;
      }
      int eq = param.indexOf('=');
      if (eq <= 0 || eq == param.length() - 1) {
        throw new IllegalArgumentException("Invalid query parameter in Worker " + label + " URI: " + uri);
      }
      String key = param.substring(0, eq);
      String value = param.substring(eq + 1);
      if (!allowedKeys.contains(key)) {
        throw new IllegalArgumentException(
          "Unsupported query parameter '" + key + "' in Worker " + label + " URI: " + uri
        );
      }
      if (value.isBlank()) {
        throw new IllegalArgumentException(key + " must not be blank in Worker " + label + " URI: " + uri);
      }
      if (params.put(key, value.trim()) != null) {
        throw new IllegalArgumentException("Duplicate " + key + " parameter in Worker " + label + " URI: " + uri);
      }
    }
    return params;
  }
}
