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
package io.github.hyshmily.zeta.testkit.hygiene;

import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ExtensionContext.Namespace;

/**
 * Stateless per-test verifier asserting that registered {@link RecordingExecutor} instances captured
 * no task failures.
 *
 * <p>JVM-wide uncaught exceptions are captured separately by {@link GlobalUncaughtExceptionListener}
 * so concurrent tests never overwrite the global default exception handler.
 */
public final class UncaughtExceptionExtension implements AfterEachCallback {

  private static final String EXECUTORS_KEY = "recording-executors";
  private static final Namespace NAMESPACE = Namespace.create(UncaughtExceptionExtension.class);

  /** Registers an executor whose captured failures will be asserted when the test finishes. */
  public static void register(ExtensionContext context, RecordingExecutor executor) {
    executors(context).add(executor);
  }

  @Override
  public void afterEach(ExtensionContext context) {
    @SuppressWarnings("unchecked")
    ConcurrentLinkedQueue<RecordingExecutor> queue = context
      .getStore(NAMESPACE)
      .get(EXECUTORS_KEY, ConcurrentLinkedQueue.class);
    if (queue == null) {
      return;
    }
    AssertionError first = null;
    RecordingExecutor executor;
    while ((executor = queue.poll()) != null) {
      try {
        executor.assertNoErrors();
      } catch (AssertionError failure) {
        if (first == null) {
          first = failure;
        } else {
          first.addSuppressed(failure);
        }
      }
    }
    if (first != null) {
      throw first;
    }
  }

  @SuppressWarnings("unchecked")
  private static ConcurrentLinkedQueue<RecordingExecutor> executors(ExtensionContext context) {
    return context
      .getStore(NAMESPACE)
      .getOrComputeIfAbsent(
        EXECUTORS_KEY,
        key -> new ConcurrentLinkedQueue<RecordingExecutor>(),
        ConcurrentLinkedQueue.class
      );
  }
}
