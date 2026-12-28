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
package io.github.hyshmily.zeta.sync.local;

import io.github.hyshmily.zeta.util.Internal;

/**
 * One key/version pair carried inside a batched sync frame encoded by
 * {@link io.github.hyshmily.zeta.transport.wire.WireCodec#encodeSyncBatch}.
 *
 * <p>A batch frame expands into per-key {@link io.github.hyshmily.zeta.sync.SyncType#INVALIDATE} or
 * {@link io.github.hyshmily.zeta.sync.SyncType#REFRESH} events on decode, so the pair travels on its
 * own and never reaches a policy or a hook.
 *
 * @param key     the cache key
 * @param version the positive data stamp
 */
@Internal
public record SyncEntry(String key, long version) {
  /** Maximum entries accepted in one decoded sync batch frame. */
  public static final int MAX_BATCH_ENTRIES = 1000;

  /** Target byte ceiling per emitted sync batch frame. */
  public static final int MAX_BATCH_BYTES = 128 * 1024;
}
