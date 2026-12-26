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

import java.util.List;

/**
 * Supplies the Worker stream endpoints the App should maintain connections to.
 *
 * <p>Implementations stay cheap and non-blocking because dynamic resolvers are polled on a
 * scheduler cadence; slow lookups delay only discovery of Workers without an active stream.
 */
@FunctionalInterface
public interface WorkerDiscovery {
  /**
   * Returns every Worker that should currently have a stream.
   *
   * <p>An empty list represents a transient outage and never closes live streams; implementations
   * return an empty list on lookup failure instead of throwing.
   *
   * @return discovered endpoints in unspecified order, never {@code null}
   */
  List<WorkerEndpoint> resolve();

  /**
   * Whether the endpoint set can change over time and should be polled periodically.
   *
   * <p>Static implementations return {@code false} to skip background polling.
   *
   * @return {@code true} for dynamic discovery, {@code false} for static lists
   */
  default boolean isDynamic() {
    return true;
  }

  /**
   * Registers an optional push notification callback invoked when backing service discovery data
   * changes (for example Kubernetes EndpointSlice, Nacos, or Consul watches).
   *
   * <p>The returned handle is closed on transport shutdown.
   *
   * @param onChange callback to invoke when endpoints may have changed
   * @return handle releasing the subscription
   */
  default AutoCloseable subscribe(Runnable onChange) {
    return () -> {};
  }
}
