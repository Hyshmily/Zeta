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
package io.github.hyshmily.zeta.testkit.diag;

import io.github.hyshmily.zeta.testkit.hygiene.RandomExtension;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ExtensionContext.Namespace;
import org.junit.jupiter.api.extension.LifecycleMethodExecutionExceptionHandler;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.junit.jupiter.api.extension.TestExecutionExceptionHandler;

/**
 * Stateless JUnit 5 extension providing per-test {@link FlightRecorder} and {@link RaceGate}
 * injection and emitting failure diagnostics without masking the original test exception.
 */
public final class DiagnosticsExtension
  implements
    AfterEachCallback,
    TestExecutionExceptionHandler,
    LifecycleMethodExecutionExceptionHandler,
    ParameterResolver
{

  private static final int MAX_DUMP_THREADS = 32;
  private static final int MAX_FRAMES_PER_THREAD = 3;
  private static final String GATE_KEY = "race-gate";
  private static final String RECORDER_KEY = "flight-recorder";
  private static final Namespace NAMESPACE = Namespace.create(DiagnosticsExtension.class);

  @Override
  public void afterEach(ExtensionContext context) {
    ManagedGate managed = context.getStore(NAMESPACE).get(GATE_KEY, ManagedGate.class);
    if (managed != null) {
      managed.close();
    }
  }

  @Override
  public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
    Class<?> type = parameterContext.getParameter().getType();
    return type == FlightRecorder.class || type == RaceGate.class;
  }

  @Override
  public Object resolveParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
    Class<?> type = parameterContext.getParameter().getType();
    if (type == FlightRecorder.class) {
      return extensionContext
        .getStore(NAMESPACE)
        .getOrComputeIfAbsent(RECORDER_KEY, key -> new FlightRecorder(), FlightRecorder.class);
    }
    return extensionContext
      .getStore(NAMESPACE)
      .getOrComputeIfAbsent(GATE_KEY, key -> new ManagedGate(), ManagedGate.class)
      .gate;
  }

  @Override
  public void handleTestExecutionException(ExtensionContext context, Throwable throwable) throws Throwable {
    emitSafely(context, throwable);
    throw throwable;
  }

  @Override
  public void handleBeforeEachMethodExecutionException(ExtensionContext context, Throwable throwable) throws Throwable {
    emitSafely(context, throwable);
    throw throwable;
  }

  @Override
  public void handleAfterEachMethodExecutionException(ExtensionContext context, Throwable throwable) throws Throwable {
    emitSafely(context, throwable);
    throw throwable;
  }

  private static void emitSafely(ExtensionContext context, Throwable throwable) {
    if (isAborted(throwable)) {
      return;
    }
    try {
      emitReport(context, throwable);
    } catch (RuntimeException ignored) {
      // Diagnostics are best-effort and must never mask the test failure.
    }
  }

  private static boolean isAborted(Throwable throwable) {
    for (Class<?> type = throwable.getClass(); type != null; type = type.getSuperclass()) {
      if ("org.opentest4j.TestAbortedException".equals(type.getName())) {
        return true;
      }
    }
    return false;
  }

  private static void emitReport(ExtensionContext context, Throwable throwable) {
    String className = context.getTestClass().map(Class::getName).orElse("UnknownClass");
    String simpleName = context.getTestClass().map(Class::getSimpleName).orElse("UnknownClass");
    String methodName = context.getTestMethod().map(Method::getName).orElse("unknownMethod");
    Long seed = RandomExtension.currentSeed(context);
    FlightRecorder recorder = context.getStore(NAMESPACE).get(RECORDER_KEY, FlightRecorder.class);

    StringBuilder report = new StringBuilder(1024);
    report
      .append("=== Zeta Test Failure Diagnostics: ")
      .append(className)
      .append('#')
      .append(methodName)
      .append(" ===\n");
    report.append("Failure: ").append(throwable).append('\n');
    report
      .append("Reproduce: ")
      .append(reproducer(className, simpleName, methodName, seed))
      .append('\n');
    if (seed != null) {
      report.append("Seed: ").append(seed).append('\n');
    }
    report.append("--- Flight Recorder ---\n");
    report.append(recorder != null ? recorder.formatTimeline() : "(no flight-recorder events)");
    if (report.charAt(report.length() - 1) != '\n') {
      report.append('\n');
    }
    report.append("--- Active Threads ---\n");
    report.append(threadSummary());

    String text = report.toString();
    System.err.print(text);
    writeLog(context, simpleName, methodName, text);
  }

  private static String reproducer(String className, String simpleName, String methodName, @Nullable Long seed) {
    String base = simpleName.endsWith("IT")
      ? "mvn verify -Dit.test=" + className + "#" + methodName
      : "mvn test -Dtest=" + className + "#" + methodName;
    return seed != null ? base + " -D" + RandomExtension.SEED_KEY + "=" + seed : base;
  }

  private static String threadSummary() {
    List<Map.Entry<Thread, StackTraceElement[]>> entries = Thread.getAllStackTraces()
      .entrySet()
      .stream()
      .sorted(
        Comparator.comparing(
          (Map.Entry<Thread, StackTraceElement[]> e) -> !e.getKey().getName().startsWith("zeta-")
        ).thenComparing(e -> e.getKey().getName())
      )
      .limit(MAX_DUMP_THREADS)
      .toList();
    StringBuilder out = new StringBuilder(512);
    for (Map.Entry<Thread, StackTraceElement[]> entry : entries) {
      Thread thread = entry.getKey();
      out
        .append(thread.getName())
        .append(" [id=")
        .append(thread.getId())
        .append(", state=")
        .append(thread.getState())
        .append(", daemon=")
        .append(thread.isDaemon())
        .append("]\n");
      StackTraceElement[] frames = entry.getValue();
      int limit = Math.min(frames.length, MAX_FRAMES_PER_THREAD);
      for (int i = 0; i < limit; i++) {
        out.append("  at ").append(frames[i]).append('\n');
      }
    }
    return out.toString();
  }

  private static void writeLog(ExtensionContext context, String simpleName, String methodName, String text) {
    String uniqueSuffix = Integer.toUnsignedString(context.getUniqueId().hashCode(), 36);
    String fileName = sanitize(simpleName) + "#" + sanitize(methodName) + "-" + uniqueSuffix + ".flight.log";
    Path reportDir = reportDir(context);
    Path file = reportDir.resolve(fileName);
    try {
      Path parent = file.getParent();
      if (parent != null) {
        Files.createDirectories(parent);
      }
      Files.writeString(file, text, StandardCharsets.UTF_8);
    } catch (IOException ignored) {
      // Best-effort log persistence must never mask the test failure.
    }
  }

  private static Path reportDir(ExtensionContext context) {
    boolean failsafe = context
      .getTestClass()
      .map(type -> type.getSimpleName().endsWith("IT"))
      .orElse(false);
    String reportFolder = failsafe ? "failsafe-reports" : "surefire-reports";
    try {
      Class<?> anchor = context.getTestClass().orElse(DiagnosticsExtension.class);
      Path base = Path.of(Objects.requireNonNull(anchor.getProtectionDomain().getCodeSource().getLocation().toURI()));
      Path target = base.getParent() != null ? base.getParent() : Path.of("target");
      return target.resolve(reportFolder);
    } catch (Exception ignored) {
      return Path.of("target", reportFolder);
    }
  }

  private static String sanitize(String raw) {
    return raw.replaceAll("[^A-Za-z0-9._-]", "_");
  }

  private static final class ManagedGate implements AutoCloseable {

    private final RaceGate gate = new RaceGate();

    @Override
    public void close() {
      gate.close();
    }
  }
}
