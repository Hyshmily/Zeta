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
package io.github.hyshmily.zeta.testkit.time;

import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ExtensionContext.Namespace;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;

/**
 * Stateless JUnit 5 extension managing one {@link VirtualClock} per test invocation.
 *
 * <p>Stores the clock in {@link ExtensionContext.Store} with a depth counter and
 * {@link AutoCloseable} fallback so nested or repeated registrations share and release a single
 * instance cleanly.
 */
public final class VirtualClockExtension implements BeforeEachCallback, AfterEachCallback, ParameterResolver {

  private static final String CLOCK_KEY = "virtual-clock";
  private static final Namespace NAMESPACE = Namespace.create(VirtualClockExtension.class);

  @Override
  @SuppressWarnings("resource") // Closed by afterEach and JUnit 5 Store auto-close.
  public void beforeEach(ExtensionContext context) {
    managed(context).depth.incrementAndGet();
  }

  @Override
  public void afterEach(ExtensionContext context) {
    ManagedClock managed = context.getStore(NAMESPACE).get(CLOCK_KEY, ManagedClock.class);
    if (managed != null && managed.depth.decrementAndGet() <= 0) {
      managed.close();
    }
  }

  @Override
  public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
    return parameterContext.getParameter().getType() == VirtualClock.class;
  }

  @Override
  @SuppressWarnings("resource") // Closed by afterEach and JUnit 5 Store auto-close.
  public Object resolveParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
    return managed(extensionContext).clock;
  }

  private static ManagedClock managed(ExtensionContext context) {
    return context.getStore(NAMESPACE).getOrComputeIfAbsent(CLOCK_KEY, key -> new ManagedClock(), ManagedClock.class);
  }

  private static final class ManagedClock implements AutoCloseable {

    private final AtomicInteger depth = new AtomicInteger();
    private final VirtualClock clock = new VirtualClock();

    @Override
    public void close() {
      clock.close();
    }
  }
}
