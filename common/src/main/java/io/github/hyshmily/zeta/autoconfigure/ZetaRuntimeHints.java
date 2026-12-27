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
package io.github.hyshmily.zeta.autoconfigure;

import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.annotation.support.ZetaEvaluationContext;
import io.github.hyshmily.zeta.endpoint.ZetaEndpoint;
import io.github.hyshmily.zeta.heat.TopKey;
import io.github.hyshmily.zeta.sync.DecisionProperties;
import io.github.hyshmily.zeta.sync.local.CacheSyncProperties;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;

/**
 * Registers static Spring AOT reflection hints for Zeta's SpEL root, wire frames, actuator/public
 * snapshots, and {@code @ConfigurationProperties} types.
 */
@Internal
public final class ZetaRuntimeHints implements RuntimeHintsRegistrar {

  private static final MemberCategory[] REFLECTION_CATEGORIES = {
    MemberCategory.INVOKE_PUBLIC_METHODS,
    MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
    MemberCategory.DECLARED_FIELDS,
  };

  private static final Class<?>[] REFLECTION_TYPES = {
    ZetaEvaluationContext.class,
    ZetaEvaluationContext.Root.class,
    WireFrame.class,
    ZetaEndpoint.class,
    TopKey.class,
    EntryView.class,
    ZetaAppProperties.class,
    ZetaCacheProperties.class,
    ZetaCircuitBreakerProperties.class,
    ZetaClusterProperties.class,
    ZetaDetectorProperties.class,
    ZetaExecutorProperties.class,
    ZetaLoadProperties.class,
    ZetaMonitorProperties.class,
    ZetaReportProperties.class,
    ZetaWarmProperties.class,
    CacheSyncProperties.class,
    DecisionProperties.class,
    TransportProperties.class,
    TransportProperties.Tls.class,
  };

  @Override
  public void registerHints(@NonNull RuntimeHints hints, @Nullable ClassLoader classLoader) {
    for (Class<?> type : REFLECTION_TYPES) {
      hints.reflection().registerType(type, REFLECTION_CATEGORIES);
    }
  }
}
