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

import io.github.hyshmily.zeta.counter.TideSnapshot;
import io.github.hyshmily.zeta.reporting.impl.ReportFeedLoop;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Publishes per-key access-count batches to the Worker via {@link ReportSink}.
 *
 * <p>The read path counts once in the shared {@code AccessCounter}, whose tide delivers
 * one flat {@link TideSnapshot} per window to {@link #publishBatch(TideSnapshot)}; the reporter
 * owns routing, batching and the feed-loop cadence tuner (design decisions: reporting).
 */
@Internal
public interface KeyReporter {
  /**
   * Publish one flushed counting batch: group the counts by target Worker (consistent-hash
   * routing) and enqueue one batch per target for asynchronous publishing.
   *
   * <p>The only path the cadence tuner samples, because it is the only one that knows the
   * window its counts accumulated over. Called on the access counter's tide deliverer
   * (single-threaded); the snapshot is borrowed and must not be retained or mutated. Failures are
   * logged inside the implementation, never propagated.
   *
   * @param batch the tide's counted keys plus the measured window they accumulated over
   *              (never {@code null}; possibly empty)
   */
  void publishBatch(TideSnapshot batch);

  /**
   * Publish a single out-of-band report that is not a tide flush
   * ({@code TagMode.REPORT_ONLY}): route and enqueue it exactly like a batch, but never
   * sample it into the cadence tuner — a one-key report says nothing about how many keys a
   * flush window would accumulate.
   *
   * @param keyCounts per-key counts to publish (never {@code null}; possibly empty)
   */
  void publishDirect(Map<String, Long> keyCounts);

  /** Start the dispatcher. Idempotent. */
  void start();

  /** Gracefully shut the dispatcher down. Idempotent. */
  void stop();

  /**
   * Dispatcher counters, or {@code null} before {@link #start()}.
   *
   * @return the current counters, or {@code null} when the dispatcher is not running
   */
  @Nullable
  DispatcherStats dispatcherStats();

  /**
   * Routing-drop counters, or {@code null} before {@link #start()}. These cover the keys that
   * never reached the dispatcher: unroutable keys, no-alive-Worker drops and batches refused
   * by the queue or the shared flush offer budget.
   *
   * @return the routing counters, or {@code null} when the reporter has not started
   */
  default @Nullable RoutingStats routingStats() {
    return null;
  }

  /**
   * A point-in-time read of the routing-drop counters.
   *
   * @param unroutableKeys keys for which no captured target was resolved; the built-in ring
   *                       retries an uncaptured owner on the admitted-target walk, so only a
   *                       custom ring outside that set still lands here
   * @param workerDeadKeys keys dropped because no Worker was alive
   * @param refusedKeys    keys in batches the queue or shared offer budget refused
   */
  record RoutingStats(long unroutableKeys, long workerDeadKeys, long refusedKeys) {}

  /**
   * The flush-cadence tuner, or {@code null} when the tuner is off.
   *
   * @return the feed loop, or {@code null}
   */
  @Nullable
  ReportFeedLoop feedLoop();

  /**
   * Number of unique keys with pending access counts. The reservoir lives in the shared
   * access counter, so a reporter that owns none answers {@code 0}.
   *
   * @return the pending key count, or {@code 0} when not tracked here
   */
  default long pendingKeyCount() {
    return 0L;
  }

  /**
   * A point-in-time read of the dispatcher's counters.
   *
   * @param depth             batches waiting in the work queue
   * @param expiredDeadTarget batches discarded because their target Worker failed the incarnation
   *                          check
   * @param expiredStale      batches discarded because they waited past the staleness bound
   * @param publishFailed     batches refused by the report sink (missing link, backpressure or
   *                          oversized frame)
   * @param dropped           batches not accepted by the dispatcher: the shared offer budget
   *                          expired, the queue stayed full past it, the dispatcher was already
   *                          closed, the batch was withdrawn after the offer during shutdown, or
   *                          the consumer's health probe failed
   */
  record DispatcherStats(int depth, long expiredDeadTarget, long expiredStale, long publishFailed, long dropped) {}
}
