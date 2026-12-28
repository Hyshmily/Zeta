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
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * The declared static endpoint list from {@code zeta.workers}, resolved once and reused on every
 * refresh, so a malformed address fails startup instead of failing a send later.
 */
@Internal
public final class FixedWorkerDiscovery implements WorkerDiscovery {

  private final List<WorkerEndpoint> endpoints;

  /**
   * Parses the configured static addresses. An omitted port defaults to
   * {@link TransportProperties#DEFAULT_PORT}.
   *
   * @param workers addresses in {@code host}, {@code host:port}, {@code [ipv6]}, or {@code [ipv6]:port} form
   * @throws IllegalArgumentException when an address is malformed, an IPv6 literal is unbracketed,
   *                                  or one resolved endpoint is declared twice
   */
  public FixedWorkerDiscovery(List<String> workers) {
    this(workers, TransportProperties.DEFAULT_PORT);
  }

  /**
   * Parses the configured static addresses, defaulting omitted ports to {@code defaultPort}.
   *
   * @param workers     addresses in {@code host}, {@code host:port}, {@code [ipv6]}, or {@code [ipv6]:port} form
   * @param defaultPort fallback port for bare hostnames in {@code [1, 65535]}
   * @throws IllegalArgumentException when {@code defaultPort} is out of range, an address is
   *                                  malformed, an IPv6 literal is unbracketed, or an endpoint repeats
   */
  public FixedWorkerDiscovery(List<String> workers, int defaultPort) {
    if (defaultPort < 1 || defaultPort > 65_535) {
      throw new IllegalArgumentException("defaultPort must be in [1, 65535], got: " + defaultPort);
    }
    List<WorkerEndpoint> parsed = new ArrayList<>(workers.size());
    Set<WorkerEndpoint> seen = new HashSet<>(CollectionSizing.capacity(workers.size()));
    for (String worker : workers) {
      WorkerEndpoint endpoint = parse(worker, defaultPort);
      if (!seen.add(endpoint)) {
        // Each endpoint gets one channel; a duplicate entry would open a second connection whose
        // greeting claims the same node id and is refused as a collision.
        throw new IllegalArgumentException("Worker address is declared more than once: " + worker);
      }
      parsed.add(endpoint);
    }
    this.endpoints = List.copyOf(parsed);
  }

  @Override
  public List<WorkerEndpoint> resolve() {
    return endpoints;
  }

  @Override
  public boolean isDynamic() {
    return false;
  }

  /**
   * Parses one static address, defaulting omitted ports to {@link TransportProperties#DEFAULT_PORT}.
   *
   * <p>Bare IPv6 literals carry multiple colons, so only the bracketed form ({@code [::1]} or
   * {@code [::1]:9090}) is accepted; brackets are stripped before constructing {@link WorkerEndpoint}.
   *
   * @param address the configured address
   * @return the parsed endpoint
   * @throws IllegalArgumentException when the address is blank or malformed
   */
  private static WorkerEndpoint parse(String address, int defaultPort) {
    String trimmed = address == null ? "" : address.trim();
    if (trimmed.isEmpty()) {
      throw new IllegalArgumentException("Worker address must not be blank");
    }
    if (trimmed.startsWith("[")) {
      int close = trimmed.indexOf(']');
      if (close <= 1) {
        throw new IllegalArgumentException(
          "Worker IPv6 address must be bracketed as [host] or [host]:port, got: " + address
        );
      }
      String host = trimmed.substring(1, close);
      if (host.isBlank()) {
        throw new IllegalArgumentException("Worker address must not be blank");
      }
      if (close == trimmed.length() - 1) {
        return new WorkerEndpoint(host, defaultPort);
      }
      if (trimmed.charAt(close + 1) != ':' || close + 2 >= trimmed.length()) {
        throw new IllegalArgumentException(
          "Worker IPv6 address must be bracketed as [host] or [host]:port, got: " + address
        );
      }
      return new WorkerEndpoint(host, parsePort(trimmed.substring(close + 2), address));
    }
    if (trimmed.indexOf('[') >= 0 || trimmed.indexOf(']') >= 0) {
      throw new IllegalArgumentException(
        "Worker IPv6 address must be bracketed as [host] or [host]:port, got: " + address
      );
    }
    int firstColon = trimmed.indexOf(':');
    if (firstColon < 0) {
      return new WorkerEndpoint(trimmed, defaultPort);
    }
    int lastColon = trimmed.lastIndexOf(':');
    if (firstColon != lastColon) {
      throw new IllegalArgumentException(
        "Worker IPv6 address must be bracketed as [host] or [host]:port, got: " + address
      );
    }
    if (firstColon == 0 || firstColon == trimmed.length() - 1) {
      throw new IllegalArgumentException("Worker address must be host or host:port, got: " + address);
    }
    String host = trimmed.substring(0, firstColon);
    if (host.isBlank()) {
      throw new IllegalArgumentException("Worker address must be host or host:port, got: " + address);
    }
    return new WorkerEndpoint(host, parsePort(trimmed.substring(firstColon + 1), address));
  }

  private static int parsePort(String rawPort, String address) {
    try {
      return Integer.parseInt(rawPort);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Worker port is not a number, got: " + address, e);
    }
  }
}
