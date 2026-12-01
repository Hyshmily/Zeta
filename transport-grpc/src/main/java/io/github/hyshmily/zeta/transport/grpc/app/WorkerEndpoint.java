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

import io.github.hyshmily.zeta.util.Internal;

/**
 * One Worker the App can dial: the node id the routing ring addresses it by, and the host and port
 * its stream endpoint listens on.
 *
 * <p>The node id is not decoration. Reports are routed to the Worker that owns the key, decisions
 * come back from that same Worker, and a reconnect is matched to its predecessor by node id — so an
 * endpoint without a stable id cannot be used here.
 *
 * @param nodeId the Worker's {@code zeta.worker.node-id}
 * @param host   the host name or address to dial
 * @param port   the stream port
 */
@Internal
public record WorkerEndpoint(String nodeId, String host, int port) {

  /** Rejects a blank identity or an out-of-range port. */
  public WorkerEndpoint {
    if (nodeId == null || nodeId.isBlank()) {
      throw new IllegalArgumentException("nodeId must not be blank");
    }
    if (host == null || host.isBlank()) {
      throw new IllegalArgumentException("host must not be blank");
    }
    if (port < 1 || port > 65_535) {
      throw new IllegalArgumentException("port out of range: " + port);
    }
  }
}
