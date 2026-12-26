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

import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ExtensionContext.Namespace;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;

/**
 * Concurrent-safe resource and executor cleanup extension scoped strictly to each test invocation.
 *
 * <p>Never inspects global thread lists; cleans up registered resources in LIFO order and verifies
 * executor termination. Tests may inject {@link Scope} directly or call the static {@code register}
 * helpers with an {@link ExtensionContext}.
 */
public final class ScopedThreadLeakExtension implements AfterEachCallback, ParameterResolver {

  private static final long TERMINATION_TIMEOUT_MS = 2_000L;
  private static final String CLEANUPS_KEY = "scoped-cleanups";
  private static final Namespace NAMESPACE = Namespace.create(ScopedThreadLeakExtension.class);

  /** Test-scoped cleanup handle injectable into {@code @ZetaIntegrationTest} methods. */
  public static final class Scope {

    private final ExtensionContext context;

    private Scope(ExtensionContext context) {
      this.context = context;
    }

    /** Registers an {@link AutoCloseable} to be closed when the test completes. */
    public <T extends AutoCloseable> T register(T resource) {
      ScopedThreadLeakExtension.register(context, resource);
      return resource;
    }

    /** Registers an {@link ExecutorService} to be shut down and verified terminated after the test. */
    public <T extends ExecutorService> T register(T executor) {
      ScopedThreadLeakExtension.register(context, executor);
      return executor;
    }
  }

  /** Registers an {@link AutoCloseable} to be closed when the test completes. */
  public static void register(ExtensionContext context, AutoCloseable resource) {
    cleanups(context).addLast(resource::close);
  }

  /** Registers an {@link ExecutorService} to be shut down and verified terminated after the test. */
  public static void register(ExtensionContext context, ExecutorService executor) {
    cleanups(context).addLast(() -> shutdownAndVerify(executor));
  }

  @Override
  public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
    return parameterContext.getParameter().getType() == Scope.class;
  }

  @Override
  public Object resolveParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
    return new Scope(extensionContext);
  }

  @Override
  public void afterEach(ExtensionContext context) throws Exception {
    @SuppressWarnings("unchecked")
    ConcurrentLinkedDeque<CleanupTask> deque = context
      .getStore(NAMESPACE)
      .get(CLEANUPS_KEY, ConcurrentLinkedDeque.class);
    if (deque == null) {
      return;
    }
    Throwable first = null;
    CleanupTask task;
    while ((task = deque.pollLast()) != null) {
      try {
        task.run();
      } catch (Throwable failure) {
        if (first == null) {
          first = failure;
        } else {
          first.addSuppressed(failure);
        }
      }
    }
    if (first == null) {
      return;
    }
    if (first instanceof Exception exception) {
      throw exception;
    }
    if (first instanceof Error error) {
      throw error;
    }
    throw new AssertionError("Scoped resource cleanup failed", first);
  }

  private static void shutdownAndVerify(ExecutorService executor) {
    if (executor.isTerminated()) {
      return;
    }
    executor.shutdownNow();
    try {
      if (!executor.awaitTermination(TERMINATION_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
        throw new AssertionError(
          "Registered ExecutorService did not terminate within " + TERMINATION_TIMEOUT_MS + " ms: " + executor
        );
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("Interrupted while awaiting ExecutorService termination: " + executor, e);
    }
  }

  @SuppressWarnings("unchecked")
  private static ConcurrentLinkedDeque<CleanupTask> cleanups(ExtensionContext context) {
    return context
      .getStore(NAMESPACE)
      .getOrComputeIfAbsent(CLEANUPS_KEY, key -> new ConcurrentLinkedDeque<CleanupTask>(), ConcurrentLinkedDeque.class);
  }

  @FunctionalInterface
  private interface CleanupTask {
    void run() throws Exception;
  }
}
