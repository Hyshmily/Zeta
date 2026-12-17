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
package io.github.hyshmily.zeta.cache;

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.sync.local.Batch;
import io.github.hyshmily.zeta.sync.local.SyncContext;
import io.github.hyshmily.zeta.sync.local.SyncEvent;
import io.github.hyshmily.zeta.sync.local.SyncHook;
import io.github.hyshmily.zeta.sync.local.SyncPolicy;
import io.github.hyshmily.zeta.sync.local.SyncType;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Test facade over {@link SyncContext} that keeps the per-message call shape the
 * semantic tests read best with. Every method wraps its event in the matching one-element
 * batch and calls the framework's default {@link SyncPolicy}.
 */
final class TestSync {

  private final SyncContext context;

  private final SyncPolicy policy = new SyncPolicy() {};

  TestSync(
    Cache<String, CacheEntry> cache,
    @Nullable CacheLoader<String, Object> loader,
    EntryLifecycle lifecycle,
    List<SyncHook> hooks
  ) {
    this(cache, loader, lifecycle, hooks, null, null);
  }

  TestSync(
    Cache<String, CacheEntry> cache,
    @Nullable CacheLoader<String, Object> loader,
    EntryLifecycle lifecycle,
    List<SyncHook> hooks,
    @Nullable SingleFlight singleFlight
  ) {
    this(cache, loader, lifecycle, hooks, singleFlight, null);
  }

  static TestSync withClock(
    Cache<String, CacheEntry> cache,
    @Nullable CacheLoader<String, Object> loader,
    EntryLifecycle lifecycle,
    List<SyncHook> hooks,
    StampClock stampClock
  ) {
    return new TestSync(cache, loader, lifecycle, hooks, null, stampClock);
  }

  private TestSync(
    Cache<String, CacheEntry> cache,
    @Nullable CacheLoader<String, Object> loader,
    EntryLifecycle lifecycle,
    List<SyncHook> hooks,
    @Nullable SingleFlight singleFlight,
    @Nullable StampClock stampClock
  ) {
    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    if (loader != null) {
      policies.setFallbackLoader(loader);
    }
    this.context = new SyncContext(
      cache,
      lifecycle,
      hooks,
      singleFlight,
      Runnable::run,
      Runnable::run,
      new BackgroundReloader(Runnable::run, Runnable::run, 30_000L, null),
      null,
      stampClock,
      null,
      null,
      policies
    );
  }

  void handleRefresh(SyncEvent event) {
    context.apply(value(event), policy);
  }

  void handlePut(SyncEvent event) {
    context.apply(value(event), policy);
  }

  void handleLocalInvalidate(SyncEvent event) {
    context.apply(value(event), policy);
  }

  void handleClearAll(long stamp) {
    context.apply(new Batch.Clear(List.of(new SyncEvent(0L, null, SyncType.INVALIDATE_ALL, stamp))), policy);
  }

  void handleClearPrefix(String prefix, long stamp) {
    context.apply(new Batch.Clear(List.of(new SyncEvent(0L, prefix, SyncType.INVALIDATE_PREFIX, stamp))), policy);
  }

  private static Batch.Value value(SyncEvent event) {
    return new Batch.Value(event, List.of(), null);
  }
}
