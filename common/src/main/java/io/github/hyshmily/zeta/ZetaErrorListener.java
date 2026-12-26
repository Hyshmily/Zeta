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
 * Spring-managed listener notified when a background task on a Zeta executor or scheduler throws.
 *
 * <p><b>Composition, not static globals.</b> Zeta keeps no thread-local or JVM-wide handler
 * registry: the Spring context composes every {@link ZetaErrorListener} bean into one ordered
 * fan-out (in {@link org.springframework.core.annotation.Order} sequence) and injects it into each
 * executor, scheduler, ordered dispatcher and background refresher that can report a failure. When
 * no bean is registered, Zeta logs the failure at {@code WARN}.
 *
 * <p><b>Failure routing.</b> A task failure is reported here and never rethrown on the executor
 * thread, so one broken task cannot kill a pool thread. Each listener in the fan-out is invoked
 * independently: a listener that throws is caught and logged at {@code ERROR} with the original
 * failure attached as suppressed, and the remaining listeners still run.
 *
 * <p><b>Contract.</b> Implementations must be thread-safe, fast and non-blocking, and must not
 * throw; callbacks run on the failing task's own thread (or the executor's worker thread for
 * rejected/after-commit work), so a slow listener delays that thread's next task. The
 * {@code context} argument is a human-readable call site (for example {@code "refresh executor"} or
 * {@code "ordered dispatcher"}), suitable as a metric tag or log field.
 *
 * <pre>{@code
 * @Bean
 * ZetaErrorListener errorListener(MeterRegistry meters) {
 *   return (context, error) ->
 *     meters.counter("zeta.task.errors", "context", context, "type", error.getClass().getSimpleName()).increment();
 * }
 * }</pre>
 */
@FunctionalInterface
public interface ZetaErrorListener {
  /**
   * Invoked when a Zeta-managed background task fails. A {@code null} error is a no-op at the
   * reporting call site; implementations receive a non-null context and throwable.
   *
   * @param context human-readable description of where the failure occurred; never {@code null}
   * @param error   the throwable raised by the task; never {@code null}
   */
  void onError(String context, Throwable error);
}
