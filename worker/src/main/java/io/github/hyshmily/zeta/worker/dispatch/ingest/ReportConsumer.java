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
 * the optional staleness filter, malformed-entry rejection and per-batch timing. Every
 * well-formed {@code (key, count)} pair is handed to {@link DetectionPipeline}, which owns the
 * window, the rules and the HOT set.
 *
 * <p>Malformed entries — a null or blank key, a non-positive count — are dropped before the
 * pipeline: a negative count would push negative mass into the sliding window and corrupt every
 * threshold downstream. Every report is fenced by incarnation: a durable queue or a bound App
 * dispatcher can outlive a Worker restart, and replaying pre-restart windows as current traffic
 * would resurrect dead hot keys.
 *
 * <p>Every gate reads a fixed-width field of the frame header, so the decoder applies all of them
 * before it sizes the batch's arrays (see {@link #acceptHeader}).
 *
 * <p>An unreadable frame or a failing entry propagates to the stream transport, which logs it and
 * discards the frame so a poison frame cannot close the stream that also carries every other key's
 * traffic (design decisions: worker pipeline).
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

  /** The single tenant this Worker serves. */
  private final String appName;

  /**
   * Constructs a single-tenant consumer.
   *
   * @param pipeline             the detection entry point
   * @param workerEpoch          this Worker incarnation's epoch
   * @param stalenessThresholdMs the optional report staleness threshold ({@code 0} disables it)
   * @param metrics              the detection-plane meters (a meter-less instance is a no-op)
   * @param appName              the tenant this Worker serves; never blank
   */
  public ReportConsumer(
    DetectionPipeline pipeline,
    long workerEpoch,
    long stalenessThresholdMs,
    WorkerDetectionMetrics metrics,
    String appName
  ) {
    this.metrics = metrics;
    this.pipeline = pipeline;
    this.workerEpoch = workerEpoch;
    this.stalenessThresholdMs = stalenessThresholdMs;
    this.appName = appName;
  }

  /** Cached gate callback so hot-path {@link #onFrame} avoids per-frame lambda allocation. */
  private final WireCodec.ReportGate headerGate = this::acceptHeader;

  /**
   * Main entry point for one inbound report frame.
   *
   * <p>The decoder applies this consumer's header gate — tenant, detection switch, incarnation fence,
   * optional staleness — before it sizes the key and count arrays, so a refused batch is dropped
   * without decoding a single key (design decisions: worker pipeline).
   *
   * @param frame the received frame, never {@code null}
   */
  public void onFrame(WireFrame frame) {
    ReportMessage message = WireCodec.decodeReport(frame, headerGate);
    if (message != null) {
      consume(message);
    }
  }

  /**
   * The decoder's header gate, in cost order: tenant, detection enabled, incarnation fence, optional
   * staleness, then the empty batch.
   *
   * <p>{@code TenantGate} enforces tenant matching at {@code startCall} on the stream; this check
   * enforces the same tenant contract per decoded report frame as defense in depth.
   *
   * @param senderApp   the reporting application's name, or {@code null} when the frame declares none
   * @param timestamp   the batch's wall-clock send time
   * @param targetEpoch the incarnation the batch was addressed to
   * @param size        the validated entry count from the decoder
   * @return {@code true} when the batch is worth decoding
   */
  private boolean acceptHeader(@Nullable String senderApp, long timestamp, long targetEpoch, int size) {
    if (!appName.equals(senderApp)) {
      log.debug("Dropped report for foreign application: expected={}, actual={}", appName, senderApp);
      return false;
    }

    if (!pipeline.enabled()) {
      metrics.countDisabledReport(size);
      return false;
    }

    if (targetEpoch != workerEpoch) {
      metrics.countEpochDroppedReport();
      log.debug(
        "Dropped report for a previous Worker incarnation: appName={}, targetEpoch={}, currentEpoch={}",
        senderApp,
        targetEpoch,
        workerEpoch
      );
      return false;
    }

    if (stalenessThresholdMs > 0) {
      long age = ageMillis(currentTimeMillis(), timestamp);
      if (age > stalenessThresholdMs) {
        metrics.countStaleDroppedReport();
        log.debug("Stale report dropped: appName={}, age={}ms", senderApp, age);
        return false;
      }
    }

    return size > 0;
  }

  /**
   * Evaluates a decoded batch with one monotonic sample and one window slice. Malformed entries are
   * counted and skipped.
   *
   * @param message the decoded report batch
   */
  private void consume(ReportMessage message) {
    int size = message.size();
    long evalStartNanos = metrics.startReportEval();
    long nowSlice = pipeline.sliceIndex(TimeSource.monotonicMillis());

    int malformed = 0;
    String[] keys = message.keys();
    long[] counts = message.counts();
    for (int i = 0; i < size; i++) {
      String key = keys[i];
      long count = counts[i];
      if (key.isBlank() || count <= 0L) {
        malformed++;
        continue;
      }
      pipeline.onReport(key, count, nowSlice);
    }

    if (malformed > 0 && log.isDebugEnabled()) {
      log.debug("Skipped {} malformed report entr(ies): appName={}, batchSize={}", malformed, message.appName(), size);
    }

    if (malformed < size) {
      metrics.recordReportEval(evalStartNanos);
    }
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
    if (((now ^ timestamp) & (now ^ diff)) < 0L) {
      return now >= 0L ? Long.MAX_VALUE : Long.MIN_VALUE;
    }
    return diff;
  }
}
