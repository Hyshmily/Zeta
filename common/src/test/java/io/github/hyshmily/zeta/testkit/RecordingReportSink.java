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
package io.github.hyshmily.zeta.testkit;

import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.transport.ReportSink;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * In-memory {@link ReportSink} capturing {@code (workerNodeId, ReportMessage)} pairs with
 * configurable acceptance and backpressure refusal modes.
 */
public final class RecordingReportSink implements ReportSink {

  /** One recorded report delivery attempt. */
  public record Entry(String workerNodeId, ReportMessage message) {}

  private final List<Entry> entries = new CopyOnWriteArrayList<>();
  private volatile boolean accepting = true;

  @Override
  public boolean publish(String workerNodeId, ReportMessage message) {
    Objects.requireNonNull(workerNodeId, "workerNodeId must not be null");
    Objects.requireNonNull(message, "message must not be null");
    entries.add(new Entry(workerNodeId, message));
    return accepting;
  }

  /** Configures subsequent publishes to return {@code true}. */
  public RecordingReportSink accept() {
    this.accepting = true;
    return this;
  }

  /** Configures subsequent publishes to simulate backpressure by returning {@code false}. */
  public RecordingReportSink backpressure() {
    this.accepting = false;
    return this;
  }

  /** Returns an immutable snapshot of all captured report entries in publish order. */
  public List<Entry> entries() {
    return List.copyOf(entries);
  }

  /** Returns an immutable snapshot of all captured report messages in publish order. */
  public List<ReportMessage> messages() {
    return entries.stream().map(Entry::message).toList();
  }

  /** Returns the number of publish attempts captured so far. */
  public int count() {
    return entries.size();
  }

  /** Removes all captured entries. */
  public void clear() {
    entries.clear();
  }
}
