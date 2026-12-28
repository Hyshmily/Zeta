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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import org.jspecify.annotations.Nullable;

/** Bounded 512-entry circular buffer capturing timestamped test diagnostics events. */
public final class FlightRecorder {

  public static final int CAPACITY = 512;

  private final @Nullable Entry[] ring = new Entry[CAPACITY];
  private long nextSeq;
  private int writeIndex;
  private int size;

  /** Single recorded timeline entry. */
  public record Entry(long seq, long nanoTime, String category, String detail) {}

  /** Appends an event, overwriting the oldest entry when at capacity. */
  public synchronized void record(String category, String detail) {
    ring[writeIndex] = new Entry(nextSeq++, System.nanoTime(), category, detail);
    writeIndex = (writeIndex + 1) % CAPACITY;
    if (size < CAPACITY) {
      size++;
    }
  }

  /** Returns an oldest-to-newest snapshot of retained entries. */
  public synchronized List<Entry> snapshot() {
    List<Entry> copy = new ArrayList<>(size);
    int start = (writeIndex - size + CAPACITY) % CAPACITY;
    for (int i = 0; i < size; i++) {
      Entry entry = ring[(start + i) % CAPACITY];
      if (entry != null) {
        copy.add(entry);
      }
    }
    return List.copyOf(copy);
  }

  /** Renders retained entries with relative millisecond offsets from the oldest entry. */
  public String formatTimeline() {
    List<Entry> entries = snapshot();
    if (entries.isEmpty()) {
      return "(no flight-recorder events)";
    }
    long base = entries.get(0).nanoTime();
    StringBuilder out = new StringBuilder(entries.size() * 64);
    for (Entry entry : entries) {
      double deltaMs = (entry.nanoTime() - base) / 1_000_000.0;
      out
        .append('#')
        .append(entry.seq())
        .append(" +")
        .append(String.format(Locale.ROOT, "%.3fms", deltaMs))
        .append(" [")
        .append(entry.category())
        .append("] ")
        .append(entry.detail())
        .append('\n');
    }
    return out.toString();
  }

  /** Clears all retained entries and resets the sequence counter. */
  public synchronized void clear() {
    Arrays.fill(ring, null);
    writeIndex = 0;
    size = 0;
    nextSeq = 0L;
  }
}
