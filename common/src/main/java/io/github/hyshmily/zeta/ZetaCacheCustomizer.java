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

/**
 * Callback interface for attaching orthogonal Caffeine hooks (listeners, scheduler, executor,
 * ticker) before Zeta builds its L1 table.
 *
 * <p>Customizers run in {@link org.springframework.core.annotation.Order} sequence before Zeta
 * applies the {@code zeta.cache.max-size} fallback, so a customizer can switch L1 to weight-based
 * eviction via {@link ZetaCacheBuilder#maximumWeight(long, java.util.function.ToIntBiFunction)}.
 * {@code recordStats()} and variable expiry are wired by Zeta.
 */
@FunctionalInterface
public interface ZetaCacheCustomizer {
  /**
   * Customize the restricted L1 cache builder.
   *
   * @param builder the builder wrapping Zeta's L1 Caffeine configuration
   */
  void customize(ZetaCacheBuilder builder);
}
