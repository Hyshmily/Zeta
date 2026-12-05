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
package io.github.hyshmily.zeta.reporting;

import io.github.hyshmily.zeta.util.Internal;
import java.util.Objects;

/**
 * A batched report of access counts sent from an app instance to the Worker.
 *
 * <p>The counts are a structure of arrays, not a {@code Map}: the reporter already holds its tide
 * snapshot as {@code String[]}/{@code long[]} and the Worker walks the batch once, so a map would
 * box two longs per key and allocate a hash node on each side of the wire for nothing. Entries are
 * valid over {@code [0, size)}; the arrays may be longer than {@code size} because the reporter's
 * shard buffers grow by doubling. The arrays are borrowed by the message and must not be mutated
 * after construction.
 *
 * @param id          time-sortable message trace ID; orders nothing
 * @param appName     the reporting application name
 * @param timestamp   wall-clock ms when the batch was assembled; the Worker's optional staleness
 *                    filter measures the report's age against it
 * @param targetEpoch the epoch of the Worker incarnation this report was routed to; the receiving
 *                    Worker drops the report unless it matches its own epoch
 * @param keys        per-key names, valid over {@code [0, size)}
 * @param counts      counts parallel to {@code keys}, positive by contract
 * @param size        number of valid entries
 */
@Internal
public record ReportMessage(
  long id,
  String appName,
  long timestamp,
  long targetEpoch,
  String[] keys,
  long[] counts,
  int size
) {
  /**
   * Largest entry count one frame may declare. A report is assembled from a local tide snapshot, so
   * a larger batch is a decoder-side failure, not a legitimate message: without the cap the declared
   * count alone sizes two arrays before a byte of payload is validated.
   */
  public static final int MAX_ENTRIES = 100_000;

  /**
   * Largest encoded report frame the reporter assembles. The entry cap alone bounds nothing about
   * the payload: 100 000 keys of ~100 bytes are ~10 MB, which the transport refuses outright, so
   * the whole frame — every key in it — is dropped without a trace. The budget also keeps a frame
   * inside the default 256 KiB HTTP/2 flow-control window, so one report does not stall the stream
   * until the peer refills it.
   */
  public static final int MAX_FRAME_BYTES = 128 * 1024;

  /** Validates the one invariant every reader relies on: {@code size} addresses both arrays. */
  public ReportMessage {
    Objects.requireNonNull(appName, "appName must not be null");
    Objects.requireNonNull(keys, "keys must not be null");
    Objects.requireNonNull(counts, "counts must not be null");
    if (size < 0 || size > keys.length || size > counts.length) {
      throw new IllegalArgumentException(
        "size " + size + " does not fit keys[" + keys.length + "] and counts[" + counts.length + ']'
      );
    }
  }
}
