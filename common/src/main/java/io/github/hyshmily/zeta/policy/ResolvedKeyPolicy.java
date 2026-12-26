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
package io.github.hyshmily.zeta.policy;

import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.util.Internal;
import org.jspecify.annotations.Nullable;

/**
 * Fully resolved policy for one key or pattern, including its optional single and batch background
 * loaders. Internal to the registry and engine; callers inspect {@link KeyPolicyView}.
 */
@Internal
public record ResolvedKeyPolicy(
  @Nullable String matchedPattern,
  Ttl ttl,
  HeatTrigger prewarm,
  KeyPolicyView.Source prewarmSource,
  HeatTrigger keepWarm,
  KeyPolicyView.Source keepWarmSource,
  @Nullable CacheLoader<Object> loader,
  @Nullable BatchCacheLoader<Object> batchLoader
) {
  /** Whether a single-key background loader is available (including one adapted from a batch loader). */
  public boolean hasLoader() {
    return loader != null;
  }

  /** Whether a native batch background loader is available. */
  public boolean hasBatchLoader() {
    return batchLoader != null;
  }
}
