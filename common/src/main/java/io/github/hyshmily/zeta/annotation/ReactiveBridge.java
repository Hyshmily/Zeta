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
package io.github.hyshmily.zeta.annotation;

import io.github.hyshmily.zeta.util.Internal;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;
import org.springframework.util.ClassUtils;
import reactor.core.publisher.Mono;

/**
 * Optional Project Reactor bridge isolated behind a classpath presence check so deployments without
 * {@code reactor-core} never load {@link Mono}.
 */
@Internal
final class ReactiveBridge {

  private static final boolean REACTOR_PRESENT = ClassUtils.isPresent(
    "reactor.core.publisher.Mono",
    ReactiveBridge.class.getClassLoader()
  );

  private ReactiveBridge() {
    throw new AssertionError("No ReactiveBridge instances");
  }

  /** Returns whether {@code reactor.core.publisher.Mono} is present on this class loader. */
  static boolean isReactorPresent() {
    return REACTOR_PRESENT;
  }

  /** Returns whether {@code type} is Reactor's {@code Mono} class when Reactor is on the classpath. */
  static boolean isMono(Class<?> type) {
    return REACTOR_PRESENT && MonoSupport.isMono(type);
  }

  /** Wraps a lazy stage supplier as a cold Reactor {@code Mono}. */
  // Returns a cold Mono erased to Object so callers avoid linking reactor-core.
  @SuppressWarnings("ReactiveStreamsUnusedPublisher")
  static Object deferMono(Supplier<? extends CompletionStage<?>> stageSupplier) {
    if (!REACTOR_PRESENT) {
      throw new IllegalStateException("Reactor Mono support requires io.projectreactor:reactor-core on the classpath");
    }
    return MonoSupport.defer(stageSupplier);
  }

  /** Adapts a Reactor {@code Mono} instance into a {@link CompletionStage}. */
  static CompletionStage<@Nullable Object> toCompletionStage(Object mono) {
    if (!REACTOR_PRESENT) {
      throw new IllegalStateException("Reactor Mono support requires io.projectreactor:reactor-core on the classpath");
    }
    return MonoSupport.toCompletionStage(mono);
  }

  private static final class MonoSupport {

    private static boolean isMono(Class<?> type) {
      return type == Mono.class;
    }

    private static Mono<?> defer(Supplier<? extends CompletionStage<?>> stageSupplier) {
      return Mono.defer(() -> Mono.fromCompletionStage(stageSupplier.get()));
    }

    @SuppressWarnings("unchecked")
    private static CompletionStage<@Nullable Object> toCompletionStage(Object value) {
      return ((Mono<@Nullable Object>) value).toFuture();
    }
  }
}
