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
package io.github.hyshmily.zeta.transport;

/**
 * One Worker stream endpoint the App can dial.
 *
 * <p>The Worker's authoritative node id is learned from the greeting heartbeat on the connection
 * rather than carried here.
 *
 * @param host host name or address to dial (trimmed on construction)
 * @param port stream port in {@code [1, 65535]}
 */
public record WorkerEndpoint(String host, int port) {
  /** Validates and trims {@code host} and validates {@code port}. */
  public WorkerEndpoint {
    if (host == null || host.isBlank()) {
      throw new IllegalArgumentException("host must not be blank");
    }
    if (port < 1 || port > 65_535) {
      throw new IllegalArgumentException("port out of range: " + port);
    }
    host = host.trim();
  }
}
