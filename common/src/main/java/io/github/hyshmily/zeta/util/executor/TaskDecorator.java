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
package io.github.hyshmily.zeta.util.executor;

import io.github.hyshmily.zeta.util.Internal;

/**
 * Captures caller-thread context (MDC, security, tenant ThreadLocals) at submission and restores it
 * around task execution. Spring Boot applications normally supply a Spring
 * {@code org.springframework.core.task.TaskDecorator} bean, which the auto-configuration adapts to
 * this functional shape.
 */
@Internal
@FunctionalInterface
public interface TaskDecorator {
  /**
   * Returns a runnable that establishes the captured context around {@code task}.
   *
   * @param task the submitted task
   * @return the decorated task actually queued
   */
  Runnable decorate(Runnable task);
}
