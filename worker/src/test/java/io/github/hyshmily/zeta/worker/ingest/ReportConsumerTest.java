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
package io.github.hyshmily.zeta.worker.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/** Transport concerns only: fence, tenant, staleness, malformed entries, and forwarding. */
@ExtendWith(MockitoExtension.class)
class ReportConsumerTest {

  private static final long EPOCH = 2L;

  @Mock
  private DetectionPipeline pipeline;

  @BeforeEach
  void enablePipeline() {
    lenient().when(pipeline.enabled()).thenReturn(true);
  }

  private ReportConsumer consumer(long stalenessMs) {
    return new ReportConsumer(pipeline, EPOCH, stalenessMs, new WorkerDetectionMetrics(null), "app");
  }

  @Test
  void dropsReportsAddressedToAnotherIncarnation() {
    consumer(0).onFrame(frame(EPOCH - 1, Map.of("k", 5L)));
    verify(pipeline).enabled();
    verifyNoMoreInteractions(pipeline);
  }

  @Test
  void dropsReportsForAnotherApplication() {
    ReportConsumer consumer = new ReportConsumer(pipeline, EPOCH, 0L, new WorkerDetectionMetrics(null), "app");

    consumer.onFrame(frame(EPOCH, Map.of("k", 1L)));
    consumer.onFrame(frame("other", TimeSource.currentTimeMillis(), EPOCH, Map.of("x", 1L)));

    verify(pipeline).enabled();
    verify(pipeline).sliceIndex(anyLong());
    verify(pipeline).onReport(eq("k"), eq(1L), anyLong());
    verify(pipeline, never()).onReport(eq("x"), eq(1L), anyLong());
    verifyNoMoreInteractions(pipeline);
  }

  @Test
  void forwardsEveryWellFormedEntry() {
    consumer(0).onFrame(frame(EPOCH, Map.of("a", 1L, "b", 2L)));
    verify(pipeline).onReport(eq("a"), eq(1L), anyLong());
    verify(pipeline).onReport(eq("b"), eq(2L), anyLong());
  }

  @Test
  void disabledDetectionDropsTheWholeBatchWithoutIteratingIt() {
    when(pipeline.enabled()).thenReturn(false);

    consumer(0).onFrame(frame(EPOCH, Map.of("a", 1L, "b", 2L)));

    verify(pipeline).enabled();
    verifyNoMoreInteractions(pipeline);
  }

  @Test
  void dropsBlankAndNonPositiveEntriesBeforeThePipeline() {
    Map<String, Long> counts = new HashMap<>();
    counts.put("ok", 3L);
    counts.put("", 1L);
    counts.put("   ", 1L);
    counts.put("zero", 0L);
    counts.put("negative", -1L);

    consumer(0).onFrame(frame(EPOCH, counts));

    verify(pipeline).onReport(eq("ok"), eq(3L), anyLong());
    verify(pipeline, never()).onReport(eq(""), eq(1L), anyLong());
    verify(pipeline, never()).onReport(eq("   "), eq(1L), anyLong());
    verify(pipeline, never()).onReport(eq("zero"), eq(0L), anyLong());
    verify(pipeline, never()).onReport(eq("negative"), eq(-1L), anyLong());
  }

  /**
   * A batch with no well-formed entry never reaches the pipeline; it must not add a near-zero
   * sample to the evaluation timer. One valid entry resets the sample count to one.
   */
  @Test
  void anAllMalformedBatchDoesNotRecordAnEvaluationSample() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try {
      ReportConsumer consumer = new ReportConsumer(pipeline, EPOCH, 0L, new WorkerDetectionMetrics(registry), "app");
      Map<String, Long> counts = new HashMap<>();
      counts.put("zero", 0L);
      counts.put("negative", -1L);

      consumer.onFrame(frame(EPOCH, counts));
      assertThat(registry.get(WorkerDetectionMetrics.METRIC_REPORT_EVAL).timer().count()).isZero();

      consumer.onFrame(frame(EPOCH, Map.of("ok", 1L)));
      assertThat(registry.get(WorkerDetectionMetrics.METRIC_REPORT_EVAL).timer().count()).isEqualTo(1L);
    } finally {
      registry.close();
    }
  }

  @Test
  void dropsReportsOlderThanTheStalenessThreshold() {
    long staleTimestamp = TimeSource.currentTimeMillis() - 5_000L;
    consumer(1_000L).onFrame(frame("app", staleTimestamp, EPOCH, Map.of("k", 5L)));
    verify(pipeline).enabled();
    verifyNoMoreInteractions(pipeline);
  }

  @Test
  void acceptsAFutureTimestampBecauseClockSkewIsNotStaleness() {
    long future = TimeSource.currentTimeMillis() + 5_000L;
    consumer(1_000L).onFrame(frame("app", future, EPOCH, Map.of("k", 5L)));
    verify(pipeline).onReport(eq("k"), eq(5L), anyLong());
  }

  @Test
  void ignoresAnEmptyBatchWithoutTouchingThePipeline() {
    consumer(0).onFrame(
      WireCodec.encodeReport(
        new ReportMessage(1L, "app", TimeSource.currentTimeMillis(), EPOCH, new String[0], new long[0], 0)
      )
    );
    verify(pipeline).enabled();
    verifyNoMoreInteractions(pipeline);
  }

  /**
   * A frame whose structure contradicts itself throws to the transport's handler boundary, which
   * logs it and drops the frame: the stream also carries every other batch, so the discard belongs
   * to the one place that owns the stream.
   */
  @Test
  void anUnreadableFrameThrowsToTheTransportBoundary() {
    byte[] truncated = WireCodec.encodeReport(
      new ReportMessage(1L, "app", TimeSource.currentTimeMillis(), EPOCH, new String[] { "k" }, new long[] { 1L }, 1)
    ).bytes();
    WireFrame frame = new WireFrame(java.util.Arrays.copyOf(truncated, truncated.length - 1));

    assertThatThrownBy(() -> consumer(0).onFrame(frame)).isInstanceOf(RuntimeException.class);
    // The header gate asked whether detection was enabled; no key was ever evaluated.
    verify(pipeline, org.mockito.Mockito.atLeastOnce()).enabled();
    verify(pipeline, org.mockito.Mockito.never()).onReport(
      org.mockito.ArgumentMatchers.anyString(),
      anyLong(),
      anyLong()
    );
    verifyNoMoreInteractions(pipeline);
  }

  /**
   * A failing entry aborts the batch and propagates: a pipeline failure is a defect, not a data
   * condition, and the transport boundary discards the frame.
   */
  @Test
  void aPipelineFailurePropagatesAndAbortsTheBatch() {
    lenient().doThrow(new IllegalStateException("boom")).when(pipeline).onReport(eq("bad"), eq(1L), anyLong());
    Map<String, Long> counts = new java.util.LinkedHashMap<>();
    counts.put("bad", 1L);
    counts.put("good", 2L);

    assertThatThrownBy(() -> consumer(0).onFrame(frame(EPOCH, counts))).isInstanceOf(IllegalStateException.class);
    verify(pipeline, never()).onReport(eq("good"), eq(2L), anyLong());
  }

  private static WireFrame frame(long epoch, Map<String, Long> counts) {
    return frame("app", TimeSource.currentTimeMillis(), epoch, counts);
  }

  private static WireFrame frame(String appName, long timestamp, long epoch, Map<String, Long> counts) {
    int size = counts.size();
    String[] keys = new String[size];
    long[] values = new long[size];
    int index = 0;
    for (Map.Entry<String, Long> entry : counts.entrySet()) {
      keys[index] = entry.getKey();
      values[index] = entry.getValue() == null ? 0L : entry.getValue();
      index++;
    }
    return WireCodec.encodeReport(new ReportMessage(1L, appName, timestamp, epoch, keys, values, size));
  }
}
