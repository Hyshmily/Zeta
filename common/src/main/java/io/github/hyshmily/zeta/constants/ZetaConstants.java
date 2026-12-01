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
package io.github.hyshmily.zeta.constants;

import io.github.hyshmily.zeta.util.Internal;

/**
 * Shared constants used across the Zeta library, organized by category.
 *
 * <p>Each nested interface groups related constants for improved discoverability. Wire layout
 * constants live with the codec that defines them
 * ({@link io.github.hyshmily.zeta.transport.wire.WireFrame},
 * {@link io.github.hyshmily.zeta.transport.wire.WireCodec}).
 */
@Internal
public interface ZetaConstants {
  /** Logged at DEBUG when a sync operation is skipped because no publisher is available. */
  String NO_SYNC_PUBLISHER_MESSAGE = "No sync publisher found, please enable zeta.sync";

  /** Increment value applied to the local TopK frequency counter on each access. */
  int TOPK_INCR = 1;

  /** Thread name prefixes for zeta thread pools. */
  @Internal
  interface Threads {
    /** General zeta operations. */
    String PREFIX_KEY = "zeta-";
    /** Shared scheduler pool. */
    String PREFIX_SCHEDULER = "zeta-scheduler";
  }
}
