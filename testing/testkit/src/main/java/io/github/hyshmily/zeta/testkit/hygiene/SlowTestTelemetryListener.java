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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.launcher.TestExecutionListener;
import org.junit.platform.launcher.TestIdentifier;
import org.junit.platform.launcher.TestPlan;

/** Records tests running at least {@value #SLOW_THRESHOLD_MS} ms and reports the top {@value #TOP_LIMIT} on completion. */
public final class SlowTestTelemetryListener implements TestExecutionListener {

  private static final int TOP_LIMIT = 10;
  private static final long NANOS_PER_MILLI = 1_000_000L;
  private static final long SLOW_THRESHOLD_MS = 500L;

  private final ConcurrentHashMap<TestIdentifier, Long> starts = new ConcurrentHashMap<>();
  private final ConcurrentLinkedQueue<Timing> slowTests = new ConcurrentLinkedQueue<>();

  @Override
  public void executionStarted(TestIdentifier testIdentifier) {
    if (testIdentifier.isTest()) {
      starts.put(testIdentifier, System.nanoTime());
    }
  }

  @Override
  public void executionFinished(TestIdentifier testIdentifier, TestExecutionResult testExecutionResult) {
    if (!testIdentifier.isTest()) {
      return;
    }
    Long start = starts.remove(testIdentifier);
    if (start == null) {
      return;
    }
    long elapsedMs = (System.nanoTime() - start) / NANOS_PER_MILLI;
    if (elapsedMs >= SLOW_THRESHOLD_MS) {
      slowTests.add(new Timing(testIdentifier.getDisplayName(), elapsedMs));
    }
  }

  @Override
  public void testPlanExecutionFinished(TestPlan testPlan) {
    List<Timing> recorded = new ArrayList<>();
    Timing item;
    while ((item = slowTests.poll()) != null) {
      recorded.add(item);
    }
    starts.clear();
    if (recorded.isEmpty()) {
      return;
    }
    String top = recorded
      .stream()
      .sorted(Comparator.comparingLong(Timing::elapsedMs).reversed())
      .limit(TOP_LIMIT)
      .map(t -> t.displayName() + "=" + t.elapsedMs() + "ms")
      .collect(Collectors.joining(", "));
    System.err.println(
      "[zeta-testkit] Slow tests (>=" + SLOW_THRESHOLD_MS + "ms): total=" + recorded.size() + ", top=[" + top + "]"
    );
  }

  private record Timing(String displayName, long elapsedMs) {}
}
