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

import io.github.hyshmily.zeta.testkit.sync.Await;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ExtensionContext.Namespace;

/**
 * Serial-only extension detecting newly leaked {@code zeta-*} threads surviving past test teardown.
 *
 * <p>Requires an exclusive {@code GLOBAL_THREADS} lock.
 */
public final class ThreadLeakExtension implements BeforeEachCallback, AfterEachCallback {

  private static final long NETTY_AWAIT_MS = 200L;
  private static final String BASELINE_KEY = "baseline-thread-ids";
  private static final List<String> TRACKED_THREAD_PREFIXES = List.of("zeta-", "grpc-default-", "pool-");
  private static final Duration DEFAULT_TEARDOWN_TIMEOUT = Duration.ofSeconds(2);
  private static final Namespace NAMESPACE = Namespace.create(ThreadLeakExtension.class);

  private final Duration teardownTimeout;

  public ThreadLeakExtension() {
    this(DEFAULT_TEARDOWN_TIMEOUT);
  }

  ThreadLeakExtension(Duration teardownTimeout) {
    this.teardownTimeout = teardownTimeout;
  }

  @Override
  public void beforeEach(ExtensionContext context) {
    Set<Long> baseline = new HashSet<>();
    for (Thread thread : Thread.getAllStackTraces().keySet()) {
      if (isTrackedZetaThread(thread)) {
        baseline.add(thread.getId());
      }
    }
    context.getStore(NAMESPACE).put(BASELINE_KEY, baseline);
  }

  @Override
  public void afterEach(ExtensionContext context) {
    @SuppressWarnings("unchecked")
    Set<Long> baseline = context.getStore(NAMESPACE).get(BASELINE_KEY, Set.class);
    if (baseline == null) {
      return;
    }
    awaitNettyGlobalExecutor();
    try {
      Await.until(() -> leakedZetaThreads(baseline).isEmpty(), teardownTimeout);
    } catch (AssertionError timeout) {
      List<Thread> leaked = leakedZetaThreads(baseline);
      if (!leaked.isEmpty()) {
        String details = leaked
          .stream()
          .sorted(Comparator.comparing(Thread::getName).thenComparingLong(Thread::getId))
          .map(t -> t.getName() + "[id=" + t.getId() + ", state=" + t.getState() + ", daemon=" + t.isDaemon() + "]")
          .collect(Collectors.joining(", "));
        throw new AssertionError(
          "Leaked " + leaked.size() + " tracked thread(s) after " + teardownTimeout + ": " + details
        );
      }
    }
  }

  private static List<Thread> leakedZetaThreads(Set<Long> baseline) {
    return Thread.getAllStackTraces()
      .keySet()
      .stream()
      .filter(Thread::isAlive)
      .filter(ThreadLeakExtension::isTrackedZetaThread)
      .filter(thread -> !baseline.contains(thread.getId()))
      .toList();
  }

  private static boolean isTrackedZetaThread(Thread thread) {
    String name = thread.getName();
    for (String prefix : TRACKED_THREAD_PREFIXES) {
      if (name.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  private static void awaitNettyGlobalExecutor() {
    for (String className : List.of(
      "io.grpc.netty.shaded.io.netty.util.concurrent.GlobalEventExecutor",
      "io.netty.util.concurrent.GlobalEventExecutor"
    )) {
      try {
        Class<?> executorClass = Class.forName(className);
        @Nullable
        Object instance = executorClass.getField("INSTANCE").get(null);
        if (instance == null) {
          continue;
        }
        Method await = executorClass.getMethod("awaitInactivity", long.class, TimeUnit.class);
        await.invoke(instance, NETTY_AWAIT_MS, TimeUnit.MILLISECONDS);
        return;
      } catch (ClassNotFoundException ignored) {
        // Try the unshaded fallback.
      } catch (ReflectiveOperationException | RuntimeException ignored) {
        // Netty is optional on the test classpath; ignore teardown edge cases.
      }
    }
  }
}
