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

import java.lang.Thread.UncaughtExceptionHandler;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;
import org.junit.platform.launcher.LauncherSession;
import org.junit.platform.launcher.LauncherSessionListener;

/**
 * Installs a single JVM-wide default uncaught-exception handler for the duration of the launcher
 * session and fails the session if any background thread escapes without its own handler.
 *
 * <p>Threads that install a thread-local {@link Thread.UncaughtExceptionHandler} never invoke the
 * JVM default handler, so intentional failure tests remain unaffected.
 */
public final class GlobalUncaughtExceptionListener implements LauncherSessionListener {

  private static final ConcurrentLinkedQueue<RecordedFailure> FAILURES = new ConcurrentLinkedQueue<>();
  private static int activeSessions;
  private static @Nullable UncaughtExceptionHandler previousHandler;

  @Override
  public void launcherSessionOpened(LauncherSession session) {
    synchronized (GlobalUncaughtExceptionListener.class) {
      if (activeSessions++ == 0) {
        FAILURES.clear();
        previousHandler = Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((thread, error) ->
          FAILURES.add(new RecordedFailure(thread.getName(), error))
        );
      }
    }
  }

  @Override
  public void launcherSessionClosed(LauncherSession session) {
    List<RecordedFailure> captured;
    synchronized (GlobalUncaughtExceptionListener.class) {
      if (activeSessions == 0 || --activeSessions > 0) {
        return;
      }
      @Nullable
      UncaughtExceptionHandler restore = previousHandler;
      previousHandler = null;
      Thread.setDefaultUncaughtExceptionHandler(restore);
      captured = drainFailures();
    }
    if (captured.isEmpty()) {
      return;
    }
    AssertionError failure = buildFailure(captured);
    System.err.println(failure.getMessage());
    for (RecordedFailure item : captured) {
      item.error().printStackTrace(System.err);
    }
    throw failure;
  }

  /**
   * Removes and returns the count of recorded failures matching {@code threadPrefix} and
   * {@code matcher}, for tests that intentionally let a fatal error escape a worker thread.
   */
  public static int consumeMatching(String threadPrefix, Predicate<Throwable> matcher) {
    int removed = 0;
    var iterator = FAILURES.iterator();
    while (iterator.hasNext()) {
      RecordedFailure item = iterator.next();
      if (item.threadName().startsWith(threadPrefix) && matcher.test(item.error())) {
        iterator.remove();
        removed++;
      }
    }
    return removed;
  }

  private static List<RecordedFailure> drainFailures() {
    List<RecordedFailure> drained = new ArrayList<>();
    RecordedFailure item;
    while ((item = FAILURES.poll()) != null) {
      drained.add(item);
    }
    return drained;
  }

  private static AssertionError buildFailure(List<RecordedFailure> captured) {
    StringBuilder message = new StringBuilder();
    message.append("[zeta-testkit] Detected ").append(captured.size()).append(" uncaught thread exception(s):");
    for (RecordedFailure item : captured) {
      message.append("\n  - thread=").append(item.threadName()).append(": ").append(item.error());
    }
    AssertionError failure = new AssertionError(message.toString(), captured.get(0).error());
    for (int i = 1; i < captured.size(); i++) {
      failure.addSuppressed(captured.get(i).error());
    }
    return failure;
  }

  private record RecordedFailure(String threadName, Throwable error) {}
}
