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
import io.github.hyshmily.zeta.util.Internal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * The declared endpoint list: {@code zeta.transport.workers[]}, resolved once and reused on
 * every refresh, so a malformed address fails startup instead of failing a send later.
 */
@Internal
public final class FixedWorkerDiscovery implements WorkerDiscovery {

  private final List<WorkerEndpoint> endpoints;

  /**
   * Parses the configured list.
   *
   * @param workers the configured Workers, each {@code node-id} plus {@code host:port}
   * @throws IllegalArgumentException when an address is not {@code host:port}, an IPv6 literal is
   *                                  not bracketed, a port is outside {@code 1..65535}, a node id is
   *                                  blank, or one node id is declared twice
   */
  public FixedWorkerDiscovery(List<TransportProperties.Worker> workers) {
    List<WorkerEndpoint> parsed = new ArrayList<>(workers.size());
    Set<String> nodeIds = new HashSet<>(workers.size());
    for (TransportProperties.Worker worker : workers) {
      String nodeId = worker.getNodeId();
      if (nodeId == null || nodeId.isBlank()) {
        throw new IllegalArgumentException("Worker node id must not be blank");
      }
      if (!nodeIds.add(nodeId)) {
        // The ring routes by node id and the live map is keyed by it: two entries for one id mean
        // the second silently replaces the first, so one configured Worker never receives traffic.
        throw new IllegalArgumentException("Worker node id '" + nodeId + "' is declared more than once");
      }
      parsed.add(parse(nodeId, worker.getAddress()));
    }
    this.endpoints = List.copyOf(parsed);
  }

  @Override
  public List<WorkerEndpoint> resolve() {
    return endpoints;
  }

  /**
   * Splits and validates one {@code host:port} address in a single pass.
   *
   * <p>A bare IPv6 literal has more than one colon, so {@code lastIndexOf(':')} would silently take
   * its final group as the port and hand the rest to the resolver as a hostname. Only the bracketed
   * form is accepted for IPv6; the brackets are address syntax, not part of the host the channel
   * resolver expects.
   *
   * @param nodeId  the Worker's routing id
   * @param address the configured address
   * @return the parsed endpoint
   * @throws IllegalArgumentException when the address is empty, malformed or out of range
   */
  private static WorkerEndpoint parse(String nodeId, String address) {
    if (address == null || address.isBlank()) {
      throw new IllegalArgumentException("Worker address must not be blank");
    }
    int colon = address.lastIndexOf(':');
    if (colon <= 0 || colon == address.length() - 1) {
      throw new IllegalArgumentException("Worker address must be host:port, got: " + address);
    }
    String host = address.substring(0, colon);
    if (host.startsWith("[")) {
      if (!host.endsWith("]")) {
        throw new IllegalArgumentException("Worker IPv6 address must be bracketed as [host]:port, got: " + address);
      }
      host = host.substring(1, host.length() - 1);
    } else if (host.indexOf(':') >= 0) {
      throw new IllegalArgumentException("Worker IPv6 address must be bracketed as [host]:port, got: " + address);
    }
    if (host.isEmpty()) {
      throw new IllegalArgumentException("Worker address must be host:port, got: " + address);
    }
    int port;
    try {
      port = Integer.parseInt(address.substring(colon + 1));
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Worker port is not a number, got: " + address, e);
    }
    if (port < 1 || port > 65_535) {
      throw new IllegalArgumentException("Worker port must be 1..65535, got: " + address);
    }
    return new WorkerEndpoint(nodeId, host, port);
  }
}
