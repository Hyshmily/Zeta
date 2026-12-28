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
package io.github.hyshmily.zeta.worker.detection.lifecycle;

import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.worker.detection.DecisionSink;

/**
 * Per-tenant routing target attached to a {@code RuleBinding} so a shared {@link CoolingScheduler}
 * dispatches each due {@link HE} back to its owning registry and decision sink without storing a
 * reference on {@link HE}.
 *
 * @param registry   owning tenant's HOT registry
 * @param dispatcher owning tenant's decision submission sink
 */
@Internal
public record CoolingTarget(HotKeyRegistry registry, DecisionSink dispatcher) {}
