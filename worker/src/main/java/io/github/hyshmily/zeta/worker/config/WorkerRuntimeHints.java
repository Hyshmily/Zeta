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
package io.github.hyshmily.zeta.worker.config;

import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.worker.endpoint.ZetaWorkerEndpoint;
import io.github.hyshmily.zeta.worker.snapshot.HotspotSnapshot;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;

/**
 * Registers static Spring AOT reflection hints for Worker configuration property classes and the
 * Worker Actuator endpoint, plus resource hints for standalone Worker defaults under {@code
 * META-INF/zeta-worker/}.
 */
@Internal
public final class WorkerRuntimeHints implements RuntimeHintsRegistrar {

  private static final MemberCategory[] REFLECTION_CATEGORIES = {
    MemberCategory.INVOKE_PUBLIC_METHODS,
    MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
    MemberCategory.DECLARED_FIELDS,
  };

  private static final Class<?>[] REFLECTION_TYPES = {
    WorkerProperties.class,
    WorkerProperties.BroadcastRate.class,
    WorkerProperties.Snapshot.class,
    WorkerProperties.SnapshotOverride.class,
    WorkerProperties.RuleDefaults.class,
    WorkerProperties.RuleSpec.class,
    WorkerProperties.TenantSpec.class,
    HotspotSnapshot.class,
    HotspotSnapshot.Entry.class,
    ZetaWorkerEndpoint.class,
  };

  @Override
  public void registerHints(@NonNull RuntimeHints hints, @Nullable ClassLoader classLoader) {
    for (Class<?> type : REFLECTION_TYPES) {
      hints.reflection().registerType(type, REFLECTION_CATEGORIES);
    }
    hints.resources().registerPattern("META-INF/zeta-worker/*");
  }
}
