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
package io.github.hyshmily.zeta.worker.dispatch.ingest;

import static io.github.hyshmily.zeta.util.TimeSource.currentTimeMillis;

import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Consumes batched per-key access counts reported by application instances.
 *
 * <p>The consumer owns transport concerns only: single-tenant app isolation, the incarnation fence,
 * the optional staleness filter, malformed-entry rejection, per-batch timing, and one error line per
 * failed entry. Every
 * well-formed {@code (key, count)} pair is handed to {@link DetectionPipeline}, which owns the
 * window, the rules and the HOT set.
 *
 * <p>Malformed entries — a null or blank key, a non-positive count — are dropped before the
 * pipeline: a negative count would push negative mass into the sliding window and corrupt every
 * threshold downstream. Every report is fenced by incarnation: a durable queue or a bound App
 * dispatcher can outlive a Worker restart, and replaying pre-restart windows as current traffic
 * would resurrect dead hot keys.
 */
@Slf4j
public class ReportConsumer {

  /** Detection-plane meters; a meter-less instance is a no-op. */
  private final WorkerDetectionMetrics metrics;

  /** The detection path: window → rules → registry. */
  private final DetectionPipeline pipeline;

  /**
   * Optional staleness filter threshold in milliseconds; {@code 0} disables it. When enabled, only
   * a positive age exceeding the threshold drops a report — a negative age (reporter clock ahead)
   * always passes, since it cannot be distinguished from a healthy fast report.
   */
  private final long stalenessThresholdMs;

  /**
   * This Worker incarnation's epoch. A report routed to another incarnation must never enter the
   * current sliding window.
   */
  private final long workerEpoch;

  /** The single tenant this Worker serves, or {@code null} to accept every report. */
  private final @Nullable String appName;

  /**
   * Constructs a single-tenant consumer.
   *
   * @param pipeline             the detection entry point
   * @param workerEpoch          this Worker incarnation's epoch
   * @param stalenessThresholdMs the optional report staleness threshold ({@code 0} disables it)
   * @param metrics              the detection-plane meters (a meter-less instance is a no-op)
   * @param appName              the tenant this Worker serves, or {@code null} to accept every report
   */
  public ReportConsumer(
    DetectionPipeline pipeline,
    long workerEpoch,
    long stalenessThresholdMs,
    WorkerDetectionMetrics metrics,
    @Nullable String appName
  ) {
    this.metrics = metrics;
    this.pipeline = pipeline;
    this.workerEpoch = workerEpoch;
    this.stalenessThresholdMs = stalenessThresholdMs;
    this.appName = appName;
  }

  /**
   * Main entry point for one inbound report frame.
   *
   * <p>Decoding owns the tenant gate: the sender's application name is read first and a foreign
   * sender's batch is dropped before its key and count arrays are allocated. An unreadable frame is
   * discarded here rather than thrown, because the stream it arrived on also carries every other
   * batch.
   *
   * @param frame the received frame, never {@code null}
   */
  public void onFrame(WireFrame frame) {
    try {
      ReportMessage message = WireCodec.decodeReport(frame, this::acceptApp);
      if (message != null) {
        consume(message);
      }
    } catch (Exception e) {
      log.error("Unreadable report frame discarded to keep the stream alive", e);
    }
  }

  /**
   * Applies the transport gates in cost order — detection enabled, incarnation fence, optional
   * staleness — then evaluates the batch with one monotonic sample and one window slice. Malformed
   * entries are counted and skipped; a per-entry failure is logged and does not abort the batch.
   *
   * @param message the decoded report batch
   */
  private void consume(ReportMessage message) {
    int size = message.size();
    if (!pipeline.enabled()) {
      metrics.countDisabledReport(size);
      return;
    }

    if (message.targetEpoch() != workerEpoch) {
      metrics.countEpochDroppedReport();
      log.debug(
        "Dropped report for a previous Worker incarnation: appName={}, targetEpoch={}, currentEpoch={}",
        message.appName(),
        message.targetEpoch(),
        workerEpoch
      );
      return;
    }

    if (stalenessThresholdMs > 0) {
      long age = ageMillis(currentTimeMillis(), message.timestamp());
      if (age > stalenessThresholdMs) {
        metrics.countStaleDroppedReport();
        log.debug("Stale report dropped: appName={}, age={}ms", message.appName(), age);
        return;
      }
    }

    if (size == 0) {
      return;
    }

    long evalStartNanos = metrics.startReportEval();
    long nowSlice = pipeline.sliceIndex(TimeSource.monotonicMillis());

    int malformed = 0;
    String[] keys = message.keys();
    long[] counts = message.counts();
    for (int i = 0; i < size; i++) {
      String key = keys[i];
      long count = counts[i];
      try {
        if (key.isBlank() || count <= 0L) {
          malformed++;
          continue;
        }

        pipeline.onReport(key, count, nowSlice);
      } catch (Exception e) {
        log.error("Error processing report entry: appName={}, key={}, count={}", message.appName(), key, count, e);
      }
    }

    if (malformed > 0 && log.isDebugEnabled()) {
      log.debug("Skipped {} malformed report entr(ies): appName={}, batchSize={}", malformed, message.appName(), size);
    }

    if (malformed < size) {
      metrics.recordReportEval(evalStartNanos);
    }
  }

  /**
   * The tenant gate passed to the decoder.
   *
   * <p>It stays on the report frame, not on the handshake: the uplink is a separate call and carries
   * no {@code Hello}, so this comparison is the only boundary that keeps another application's
   * counts out of this Worker's single-tenant detection window.
   *
   * @param senderApp the reporting application's name
   * @return {@code true} when this Worker serves the sender
   */
  private boolean acceptApp(@Nullable String senderApp) {
    if (appName != null && !appName.equals(senderApp)) {
      log.debug("Dropped report for foreign application: expected={}, actual={}", appName, senderApp);
      return false;
    }
    return true;
  }

  /**
   * Age of a report without wrapping at the {@code long} limits: an impossible timestamp
   * ({@code Long.MIN_VALUE}) is treated as maximally stale, while a future timestamp stays
   * negative and passes the filter.
   *
   * <p>A subtraction overflows exactly when the operands' signs differ and the difference's sign
   * differs from the minuend's; that is the test below, so the saturation needs no arithmetic
   * exception — a malformed batch must not allocate a stack trace on the consumer thread.
   *
   * @param now       the current wall-clock millisecond
   * @param timestamp the report's wall-clock millisecond
   * @return the age in milliseconds, or {@link Long#MAX_VALUE} for an impossible timestamp
   */
  private static long ageMillis(long now, long timestamp) {
    long diff = now - timestamp;
    return ((now ^ timestamp) & (now ^ diff)) < 0L ? Long.MAX_VALUE : diff;
  }
}
