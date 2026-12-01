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
import java.util.List;

/**
 * Where the App's Worker endpoints come from. The static list is one implementation; a headless
 * Service's SRV records are the other.
 *
 * <p>Implementations must be cheap and non-blocking enough to call on a scheduler: they are
 * queried at startup and then on a fixed cadence, and a slow lookup delays only the discovery of a
 * Worker that has no connection yet.
 */
@Internal
public interface WorkerDiscovery {

  /**
   * Returns every Worker that should have a stream right now.
   *
   * <p>An empty result is treated as a transient outage rather than a scale-down to zero: a
   * resolver that briefly answers nothing must not close every live stream. Failures should be
   * reported as an empty list, not thrown.
   *
   * @return the endpoints, order unspecified, never {@code null}
   */
  List<WorkerEndpoint> resolve();
}
