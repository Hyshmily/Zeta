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

import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.util.Internal;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Routes background task failures to an injected {@link ZetaErrorListener} (or logs at
 * {@code WARN} when absent) without mutable static state.
 */
@Internal
@Slf4j
public final class TaskErrors {

  private TaskErrors() {
    throw new AssertionError("No TaskErrors instances");
  }

  /**
   * Reports {@code error} to {@code listener}, or logs at {@code WARN} when {@code listener} is
   * {@code null}. Never throws.
   *
   * @param listener optional listener; {@code null} falls back to a {@code WARN} log
   * @param context  human-readable description of where the failure occurred
   * @param error    the throwable to report; {@code null} is a no-op
   */
  public static void report(@Nullable ZetaErrorListener listener, String context, @Nullable Throwable error) {
    if (error == null) {
      return;
    }
    if (listener == null) {
      log.warn("{} — uncaught exception", context, error);
      return;
    }
    try {
      listener.onError(context, error);
    } catch (Throwable listenerError) {
      if (listenerError != error) {
        listenerError.addSuppressed(error);
      }
      log.error("ZetaErrorListener threw while handling '{}'", context, listenerError);
    }
  }

  /**
   * Composes an ordered list of listeners into a single listener, isolating failures across
   * listeners.
   *
   * @param listeners the ordered listeners (may be empty)
   * @return {@code null} when empty, the sole listener when size is 1, or a fan-out wrapper
   */
  public static @Nullable ZetaErrorListener compose(List<ZetaErrorListener> listeners) {
    if (listeners.isEmpty()) {
      return null;
    }
    if (listeners.size() == 1) {
      return listeners.get(0);
    }
    List<ZetaErrorListener> snapshot = List.copyOf(listeners);
    return (context, error) -> {
      for (ZetaErrorListener listener : snapshot) {
        report(listener, context, error);
      }
    };
  }
}
