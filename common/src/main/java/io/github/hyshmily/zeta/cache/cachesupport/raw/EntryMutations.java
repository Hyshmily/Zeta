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
package io.github.hyshmily.zeta.cache.cachesupport.raw;

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.util.Internal;
import java.util.function.UnaryOperator;
import org.jspecify.annotations.Nullable;

/**
 * The atomic entry-mutation primitive: one {@code compute} on the L1 bin, returning the newly
 * written entry when the bin changed or {@code null} when untouched or removed.
 *
 * <p>Every read-modify-write of an entry has the same shape — decide from the resident snapshot,
 * rebuild or remove it, and report whether this call applied. Outcome is derived by reference
 * identity: the input instance means "no change", a new instance means "rewritten", {@code null}
 * means "removed". The mutation runs on absent keys too so callers can write or record state in the
 * same bin lock.
 */
@Internal
public final class EntryMutations {

  private EntryMutations() {}

  /**
   * Applies one copy-on-write mutation and returns the newly written entry when the bin changed, or
   * {@code null} when the entry was left untouched or removed.
   *
   * @param cache    the L1 table
   * @param key      the key to mutate
   * @param mutation receives the current entry ({@code null} when absent) and returns the entry to
   *                 store: the same instance for "no change", a new instance for a rewrite, or
   *                 {@code null} for a removal
   * @return the newly stored entry, or {@code null} when unchanged or removed
   */
  public static @Nullable CacheEntry applyChanged(
    Cache<String, CacheEntry> cache,
    String key,
    UnaryOperator<@Nullable CacheEntry> mutation
  ) {
    @Nullable
    CacheEntry[] written = new CacheEntry[1];
    cache
      .asMap()
      .compute(key, (k, existing) -> {
        CacheEntry next = mutation.apply(existing);
        if (next != existing) {
          written[0] = next;
        }
        return next;
      });
    return written[0];
  }
}
