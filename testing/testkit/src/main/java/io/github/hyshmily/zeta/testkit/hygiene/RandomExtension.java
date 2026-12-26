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

import java.lang.reflect.Method;
import java.util.SplittableRandom;
import java.util.random.RandomGenerator;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ExtensionContext.Namespace;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.junit.jupiter.api.extension.TestExecutionExceptionHandler;

/**
 * Stateless extension supplying a deterministic {@link RandomGenerator} seeded from
 * {@code -Dzeta.test.seed} (or {@link System#nanoTime()} when unset) and printing the seed on
 * failure.
 */
public final class RandomExtension implements BeforeEachCallback, ParameterResolver, TestExecutionExceptionHandler {

  public static final String SEED_KEY = "zeta.test.seed";
  private static final String GENERATOR_KEY = "random-generator";
  private static final Namespace NAMESPACE = Namespace.create(RandomExtension.class);

  /** Returns the active seed for {@code context}, or {@code null} if {@link RandomExtension} has not run. */
  public static @Nullable Long currentSeed(ExtensionContext context) {
    return context.getStore(NAMESPACE).get(SEED_KEY, Long.class);
  }

  @Override
  public void beforeEach(ExtensionContext context) {
    seed(context);
  }

  @Override
  public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
    Class<?> type = parameterContext.getParameter().getType();
    return type == RandomGenerator.class || type == SplittableRandom.class;
  }

  @Override
  public Object resolveParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
    long activeSeed = seed(extensionContext);
    return extensionContext
      .getStore(NAMESPACE)
      .getOrComputeIfAbsent(GENERATOR_KEY, key -> new SplittableRandom(activeSeed), SplittableRandom.class);
  }

  @Override
  public void handleTestExecutionException(ExtensionContext context, Throwable throwable) throws Throwable {
    @Nullable
    Long activeSeed = currentSeed(context);
    if (activeSeed != null) {
      String className = context.getTestClass().map(Class::getName).orElse("UnknownClass");
      String methodName = context.getTestMethod().map(Method::getName).orElse("unknownMethod");
      System.err.println(
        "[zeta-testkit] Failure seed for " + className + "#" + methodName + ": -D" + SEED_KEY + "=" + activeSeed
      );
    }
    throw throwable;
  }

  private static long seed(ExtensionContext context) {
    return context.getStore(NAMESPACE).getOrComputeIfAbsent(SEED_KEY, key -> resolveSeed(), Long.class);
  }

  private static long resolveSeed() {
    @Nullable
    String configured = System.getProperty(SEED_KEY);
    if (configured != null && !configured.isBlank()) {
      return Long.parseLong(configured.trim());
    }
    return System.nanoTime();
  }
}
