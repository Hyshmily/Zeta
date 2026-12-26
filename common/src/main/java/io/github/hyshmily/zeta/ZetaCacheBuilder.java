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
package io.github.hyshmily.zeta;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.RemovalListener;
import com.github.benmanes.caffeine.cache.Scheduler;
import com.github.benmanes.caffeine.cache.Ticker;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Objects;
import java.util.concurrent.Executor;
import org.jspecify.annotations.Nullable;

/**
 * Restricted builder passed to {@link ZetaCacheCustomizer} so applications can attach orthogonal
 * Caffeine hooks without touching internal entry types, sizing, stats, or expiration.
 */
public final class ZetaCacheBuilder {

  private final Caffeine<String, CacheEntry> delegate;
  private final TtlPolicy ttlPolicy;

  @Internal
  public ZetaCacheBuilder(Caffeine<String, CacheEntry> delegate, TtlPolicy ttlPolicy) {
    this.delegate = Objects.requireNonNull(delegate, "delegate");
    this.ttlPolicy = Objects.requireNonNull(ttlPolicy, "ttlPolicy");
  }

  /** Attaches a removal listener observing immutable {@link EntryView} snapshots. */
  public ZetaCacheBuilder removalListener(RemovalListener<String, EntryView> listener) {
    Objects.requireNonNull(listener, "listener");
    delegate.removalListener(adapt(listener));
    return this;
  }

  /** Attaches an eviction listener observing immutable {@link EntryView} snapshots. */
  public ZetaCacheBuilder evictionListener(RemovalListener<String, EntryView> listener) {
    Objects.requireNonNull(listener, "listener");
    delegate.evictionListener(adapt(listener));
    return this;
  }

  /** Sets the Caffeine maintenance scheduler. */
  public ZetaCacheBuilder scheduler(Scheduler scheduler) {
    delegate.scheduler(Objects.requireNonNull(scheduler, "scheduler"));
    return this;
  }

  /** Sets the executor used for Caffeine maintenance and removal notifications. */
  public ZetaCacheBuilder executor(Executor executor) {
    delegate.executor(Objects.requireNonNull(executor, "executor"));
    return this;
  }

  /** Sets the Caffeine ticker. */
  public ZetaCacheBuilder ticker(Ticker ticker) {
    delegate.ticker(Objects.requireNonNull(ticker, "ticker"));
    return this;
  }

  private RemovalListener<String, CacheEntry> adapt(RemovalListener<String, EntryView> listener) {
    return (@Nullable String key, @Nullable CacheEntry entry, RemovalCause cause) -> {
      EntryView view =
        entry == null ? null : ttlPolicy.view(entry, io.github.hyshmily.zeta.util.TimeSource.monotonicMillis());
      listener.onRemoval(key, view, cause);
    };
  }
}
