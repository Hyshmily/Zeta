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
 * One key/version pair carried inside a batched sync invalidation frame encoded by
 * {@link io.github.hyshmily.zeta.transport.wire.WireCodec#encodeSyncBatch}.
 *
 * <p>A batch frame is the only wire shape that is not a {@link SyncEvent}: it carries entries that
 * the decoder expands into per-key {@link SyncType#INVALIDATE} events, so the pair travels on its
 * own and never reaches a policy or a hook.
 *
 * @param key     the cache key to invalidate
 * @param version the positive invalidation data stamp
 */
@Internal
public record SyncEntry(String key, long version) {
  /** Maximum entries accepted in one decoded batch invalidation frame. */
  public static final int MAX_BATCH_ENTRIES = 1000;

  /** Target byte ceiling per emitted batch invalidation frame. */
  public static final int MAX_BATCH_BYTES = 128 * 1024;
}
