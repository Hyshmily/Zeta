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

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import org.jspecify.annotations.Nullable;

/**
 * Classpath fallback binding {@link ClockControl} directly to {@code TimeSource} via
 * {@link MethodHandles#publicLookup()} when no {@link java.util.ServiceLoader} provider is present.
 */
final class ReflectiveClockControl implements ClockControl {

  private static final String TIME_SOURCE_CLASS = "io.github.hyshmily.zeta.util.TimeSource";

  private final MethodHandle freeze;
  private final MethodHandle clear;
  private final MethodHandle reset;

  private ReflectiveClockControl(MethodHandle freeze, MethodHandle clear, MethodHandle reset) {
    this.freeze = freeze;
    this.clear = clear;
    this.reset = reset;
  }

  static @Nullable ClockControl probe() {
    try {
      Class<?> timeSource = Class.forName(TIME_SOURCE_CLASS);
      MethodHandles.Lookup lookup = MethodHandles.publicLookup();
      MethodHandle freeze = lookup.findStatic(
        timeSource,
        "freeze",
        MethodType.methodType(void.class, long.class, long.class)
      );
      MethodHandle clear = lookup.findStatic(timeSource, "unfreeze", MethodType.methodType(void.class));
      MethodHandle reset = lookup.findStatic(timeSource, "resetClock", MethodType.methodType(void.class));
      return new ReflectiveClockControl(freeze, clear, reset);
    } catch (ClassNotFoundException ignored) {
      return null;
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("Failed to bind ClockControl to " + TIME_SOURCE_CLASS, e);
    }
  }

  @Override
  public void freeze(long wallMs, long monoMs) {
    try {
      freeze.invokeExact(wallMs, monoMs);
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Throwable e) {
      throw new IllegalStateException("Failed to freeze TimeSource", e);
    }
  }

  @Override
  public void clear() {
    try {
      clear.invokeExact();
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Throwable e) {
      throw new IllegalStateException("Failed to clear TimeSource test clock", e);
    }
  }

  @Override
  public void reset() {
    try {
      reset.invokeExact();
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Throwable e) {
      throw new IllegalStateException("Failed to reset TimeSource", e);
    }
  }
}
