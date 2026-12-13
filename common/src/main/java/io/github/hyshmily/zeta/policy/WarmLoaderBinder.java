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

import io.github.hyshmily.zeta.util.Internal;

/**
 * One source of background loaders that must be bound before the policy registry freezes.
 *
 * <p>The annotation layer and a {@link ZetaWarmConfigurer} register through different doors — the
 * first needs the proxied bean instance, the second already holds a lambda — so the finalizer runs
 * every binder after the configurers and before {@link KeyPolicyRegistry#validateAndFreeze()}. A
 * binder that registered later would land after the snapshot it should have been part of.
 */
@Internal
@FunctionalInterface
public interface WarmLoaderBinder {
  /** Bind every loader this source owns. */
  void bindAll();
}
