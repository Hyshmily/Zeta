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
import java.util.List;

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
   * @throws IllegalArgumentException when an address is not {@code host:port}, or a node id is blank
   */
  public FixedWorkerDiscovery(List<TransportProperties.Worker> workers) {
    List<WorkerEndpoint> parsed = new ArrayList<>(workers.size());
    for (TransportProperties.Worker worker : workers) {
      parsed.add(new WorkerEndpoint(worker.getNodeId(), host(worker.getAddress()), port(worker.getAddress())));
    }
    this.endpoints = List.copyOf(parsed);
  }

  @Override
  public List<WorkerEndpoint> resolve() {
    return endpoints;
  }

  private static String host(String address) {
    int colon = address.lastIndexOf(':');
    if (colon <= 0 || colon == address.length() - 1) {
      throw new IllegalArgumentException("Worker address must be host:port, got: " + address);
    }
    String host = address.substring(0, colon);
    // A bracketed IPv6 literal is the only unambiguous host form here; the brackets are address
    // syntax, not part of the hostname the channel resolver expects.
    if (host.startsWith("[") && host.endsWith("]")) {
      host = host.substring(1, host.length() - 1);
    }
    if (host.isEmpty()) {
      throw new IllegalArgumentException("Worker address must be host:port, got: " + address);
    }
    return host;
  }

  private static int port(String address) {
    int colon = address.lastIndexOf(':');
    try {
      return Integer.parseInt(address.substring(colon + 1));
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Worker port is not a number, got: " + address, e);
    }
  }
}
