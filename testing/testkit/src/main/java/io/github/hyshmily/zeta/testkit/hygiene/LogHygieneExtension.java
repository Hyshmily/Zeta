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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ExtensionContext.Namespace;
import org.slf4j.LoggerFactory;

/**
 * Attaches a thread-scoped Logback appender to the root logger and fails the test on unexpected
 * WARN/ERROR logs from the test thread or any Netty {@code ResourceLeakDetector} {@code LEAK:}
 * ERROR event.
 */
public final class LogHygieneExtension implements BeforeEachCallback, AfterEachCallback {

  private static final String APPENDER_KEY = "log-hygiene-appender";
  private static final String[] BACKGROUND_WARN_LOGGER_PREFIXES = {
    "io.github.hyshmily.zeta",
    "io.grpc.",
    "io.grpc.netty.shaded.",
    "io.netty.",
  };
  private static final Namespace NAMESPACE = Namespace.create(LogHygieneExtension.class);

  @Override
  public void beforeEach(ExtensionContext context) {
    if (!(LoggerFactory.getILoggerFactory() instanceof LoggerContext loggerContext)) {
      return;
    }
    Logger root = loggerContext.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
    CaptureAppender appender = new CaptureAppender(Thread.currentThread().getId());
    appender.setName("zeta-log-hygiene-" + Thread.currentThread().getId() + "-" + System.nanoTime());
    appender.setContext(loggerContext);
    appender.start();
    root.addAppender(appender);
    context.getStore(NAMESPACE).put(APPENDER_KEY, new ManagedAppender(root, appender));
  }

  @Override
  public void afterEach(ExtensionContext context) {
    ManagedAppender managed = context.getStore(NAMESPACE).remove(APPENDER_KEY, ManagedAppender.class);
    if (managed == null) {
      return;
    }
    managed.close();
    List<ILoggingEvent> violations = managed.appender().drain();
    if (violations.isEmpty()) {
      return;
    }
    String details = violations.stream().map(LogHygieneExtension::formatEvent).collect(Collectors.joining("\n  - "));
    throw new AssertionError("Captured " + violations.size() + " unexpected log event(s):\n  - " + details);
  }

  private static String formatEvent(ILoggingEvent event) {
    return (
      event.getLevel() +
      " [" +
      event.getLoggerName() +
      "] (" +
      event.getThreadName() +
      ") " +
      event.getFormattedMessage()
    );
  }

  private static final class CaptureAppender extends AppenderBase<ILoggingEvent> {

    private final long ownerThreadId;
    private final ConcurrentLinkedQueue<ILoggingEvent> events = new ConcurrentLinkedQueue<>();

    private CaptureAppender(long ownerThreadId) {
      this.ownerThreadId = ownerThreadId;
    }

    @Override
    protected void append(ILoggingEvent event) {
      @Nullable
      Level level = event.getLevel();
      if (level == null || !level.isGreaterOrEqual(Level.WARN)) {
        return;
      }
      boolean onOwnerThread = Thread.currentThread().getId() == ownerThreadId;
      if (onOwnerThread || level.isGreaterOrEqual(Level.ERROR) || isBackgroundWarnLogger(event.getLoggerName())) {
        events.add(event);
      }
    }

    private static boolean isBackgroundWarnLogger(@Nullable String loggerName) {
      if (loggerName == null) {
        return false;
      }
      for (String prefix : BACKGROUND_WARN_LOGGER_PREFIXES) {
        if (loggerName.startsWith(prefix)) {
          return true;
        }
      }
      return false;
    }

    private List<ILoggingEvent> drain() {
      List<ILoggingEvent> drained = new ArrayList<>();
      ILoggingEvent event;
      while ((event = events.poll()) != null) {
        drained.add(event);
      }
      return drained;
    }
  }

  private record ManagedAppender(Logger root, CaptureAppender appender) implements AutoCloseable {
    @Override
    public void close() {
      root.detachAppender(appender);
      appender.stop();
    }
  }
}
