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
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.concurrent.ThreadFactory;
import org.jspecify.annotations.Nullable;

/**
 * Reflective {@link MethodHandle} bridge to JDK 21+ virtual-thread builders so Java 17 bytecode
 * can create named virtual-thread factories without a JDK 21 compile dependency.
 */
@Internal
public final class VirtualThreads {

  private static final int UNPINNED_MONITORS_MIN_FEATURE = 24;

  private static final @Nullable MethodHandle OF_VIRTUAL;
  private static final @Nullable MethodHandle NAME_START;
  private static final @Nullable MethodHandle FACTORY;

  static {
    MethodHandle ofVirtual = null;
    MethodHandle nameStart = null;
    MethodHandle factory = null;
    try {
      MethodHandles.Lookup lookup = MethodHandles.publicLookup();
      Class<?> builderType = Class.forName("java.lang.Thread$Builder");
      Class<?> ofVirtualType = Class.forName("java.lang.Thread$Builder$OfVirtual");
      ofVirtual = lookup.findStatic(Thread.class, "ofVirtual", MethodType.methodType(ofVirtualType));
      nameStart = lookup.findVirtual(
        ofVirtualType,
        "name",
        MethodType.methodType(ofVirtualType, String.class, long.class)
      );
      factory = lookup.findVirtual(builderType, "factory", MethodType.methodType(ThreadFactory.class));
    } catch (ReflectiveOperationException | LinkageError unavailable) {
      ofVirtual = null;
      nameStart = null;
      factory = null;
    }
    OF_VIRTUAL = ofVirtual;
    NAME_START = nameStart;
    FACTORY = factory;
  }

  private VirtualThreads() {
    throw new AssertionError("No VirtualThreads instances");
  }

  /**
   * Returns whether this runtime exposes {@code Thread.ofVirtual()} and named virtual-thread
   * factories.
   */
  public static boolean isSupported() {
    return OF_VIRTUAL != null && NAME_START != null && FACTORY != null;
  }

  /**
   * Returns whether this runtime supports virtual threads without monitor pinning (JDK 24+,
   * JEP 491).
   */
  public static boolean supportsUnpinnedMonitors() {
    return isSupported() && Runtime.version().feature() >= UNPINNED_MONITORS_MIN_FEATURE;
  }

  /**
   * Creates a {@link ThreadFactory} producing virtual threads named {@code <prefix>-0},
   * {@code <prefix>-1}, and so on.
   *
   * @param prefix non-blank thread name prefix; a trailing {@code -} is added when absent
   * @return a factory for named virtual threads
   * @throws IllegalArgumentException      when {@code prefix} is null or blank
   * @throws UnsupportedOperationException when virtual threads are unavailable on this JVM
   */
  public static ThreadFactory factory(String prefix) {
    if (prefix == null || prefix.isBlank()) {
      throw new IllegalArgumentException("prefix must not be blank");
    }
    MethodHandle ofVirtual = OF_VIRTUAL;
    MethodHandle nameStart = NAME_START;
    MethodHandle factory = FACTORY;
    if (ofVirtual == null || nameStart == null || factory == null) {
      throw new UnsupportedOperationException("Virtual threads are not supported on this JVM");
    }
    String normalized = prefix.endsWith("-") ? prefix : prefix + "-";
    try {
      Object builder = ofVirtual.invoke();
      builder = nameStart.invoke(builder, normalized, 0L);
      return (ThreadFactory) factory.invoke(builder);
    } catch (RuntimeException | Error failure) {
      throw failure;
    } catch (Throwable failure) {
      throw new IllegalStateException(
        "Failed to create virtual ThreadFactory for prefix '" + normalized + "'",
        failure
      );
    }
  }
}
