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

import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.SliceTotalWindow;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Consumes batched per-key access counts reported by application instances.
 *
 * <p>Applies fixed-width header gates (tenant match, detection enablement, incarnation epoch fence,
 * non-empty batch) before decoding the key/count arrays, then hands valid entries to
 * {@link DetectionPipeline}.
 */
@Slf4j
public class ReportConsumer {

  private final @Nullable SliceTotalWindow trafficWindow;
  private final WorkerDetectionMetrics metrics;
  private final DetectionPipeline pipeline;
  private final long workerEpoch;
  private final String appName;

  /** Cached gate callback avoiding per-frame lambda allocation. */
  private final WireCodec.ReportGate headerGate = this::acceptHeader;

  /**
   * Constructs a report consumer without a tenant-level traffic window.
   *
   * @param pipeline    detection entry point
   * @param workerEpoch this Worker incarnation's epoch
   * @param metrics     detection-plane meters
   * @param appName     tenant this Worker serves; never blank
   */
  public ReportConsumer(DetectionPipeline pipeline, long workerEpoch, WorkerDetectionMetrics metrics, String appName) {
    this(pipeline, workerEpoch, metrics, appName, null);
  }

  /**
   * Constructs a report consumer with an optional tenant-level traffic window updated once per
   * batch with the total valid access count.
   *
   * @param pipeline      detection entry point
   * @param workerEpoch   this Worker incarnation's epoch
   * @param metrics       detection-plane meters
   * @param appName       tenant this Worker serves; never blank
   * @param trafficWindow optional tenant-level sliding window total
   */
  public ReportConsumer(
    DetectionPipeline pipeline,
    long workerEpoch,
    WorkerDetectionMetrics metrics,
    String appName,
    @Nullable SliceTotalWindow trafficWindow
  ) {
    this.metrics = metrics;
    this.pipeline = pipeline;
    this.workerEpoch = workerEpoch;
    this.appName = appName;
    this.trafficWindow = trafficWindow;
  }

  /**
   * Decodes and processes one inbound report frame if its header passes all gates.
   *
   * @param frame received wire frame
   */
  public void onFrame(WireFrame frame) {
    ReportMessage message = WireCodec.decodeReport(frame, headerGate);
    if (message != null) {
      consume(message);
    }
  }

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
    return size > 0;
  }

  private void consume(ReportMessage message) {
    int size = message.size();
    long evalStartNanos = metrics.startReportEval();
    long nowSlice = pipeline.sliceIndex(TimeSource.monotonicMillis());
    RuleResolver.View view = pipeline.snapshotView();

    int malformed = 0;
    long batchTotal = 0L;
    String[] keys = message.keys();
    long[] counts = message.counts();
    for (int i = 0; i < size; i++) {
      String key = keys[i];
      long count = counts[i];
      if (key.isBlank() || count <= 0L) {
        malformed++;
        continue;
      }
      batchTotal = count > Long.MAX_VALUE - batchTotal ? Long.MAX_VALUE : batchTotal + count;
      pipeline.onReport(view, key, count, nowSlice);
    }

    if (trafficWindow != null && batchTotal > 0L) {
      trafficWindow.record(nowSlice, batchTotal);
    }
    if (malformed > 0 && log.isDebugEnabled()) {
      log.debug("Skipped {} malformed report entr(ies): appName={}, batchSize={}", malformed, message.appName(), size);
    }
    if (malformed < size) {
      metrics.recordReportEval(evalStartNanos);
    }
  }
}
