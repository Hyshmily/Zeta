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
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

/** Unit tests for {@link ReportConsumer} tenant, epoch, enablement, malformed-entry, and error contracts. */
@ZetaUnitTest
@ResourceLock(value = ZetaLocks.TIME_SOURCE, mode = ResourceAccessMode.READ)
@ExtendWith(MockitoExtension.class)
class ReportConsumerTest {

  private static final long EPOCH = 2L;

  @Mock
  private DetectionPipeline pipeline;

  @Mock
  private RuleResolver.View view;

  @BeforeEach
  void enablePipeline() {
    lenient().when(pipeline.enabled()).thenReturn(true);
    lenient().when(pipeline.snapshotView()).thenReturn(view);
  }

  private ReportConsumer consumer() {
    return new ReportConsumer(pipeline, EPOCH, new WorkerDetectionMetrics(null), "app");
  }

  @Test
  void dropsReportsAddressedToAnotherIncarnation() {
    consumer().onFrame(frame(EPOCH - 1, Map.of("k", 5L)));
    verify(pipeline).enabled();
    verifyNoMoreInteractions(pipeline);
  }

  @Test
  void dropsReportsForAnotherApplication() {
    ReportConsumer consumer = consumer();
    consumer.onFrame(frame(EPOCH, Map.of("k", 1L)));
    consumer.onFrame(frame("other", TimeSource.currentTimeMillis(), EPOCH, Map.of("x", 1L)));

    verify(pipeline).enabled();
    verify(pipeline).sliceIndex(anyLong());
    verify(pipeline).snapshotView();
    verify(pipeline).onReport(eq(view), eq("k"), eq(1L), anyLong(), eq(WorkerState.ACTIVE));
    verify(pipeline, never()).onReport(eq(view), eq("x"), eq(1L), anyLong(), eq(WorkerState.ACTIVE));
    verifyNoMoreInteractions(pipeline);
  }

  @Test
  void forwardsEveryWellFormedEntry() {
    consumer().onFrame(frame(EPOCH, Map.of("a", 1L, "b", 2L)));
    verify(pipeline).snapshotView();
    verify(pipeline).onReport(eq(view), eq("a"), eq(1L), anyLong(), eq(WorkerState.ACTIVE));
    verify(pipeline).onReport(eq(view), eq("b"), eq(2L), anyLong(), eq(WorkerState.ACTIVE));
  }

  @Test
  void disabledDetectionDropsTheWholeBatchWithoutIteratingIt() {
    when(pipeline.enabled()).thenReturn(false);
    consumer().onFrame(frame(EPOCH, Map.of("a", 1L, "b", 2L)));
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

    consumer().onFrame(frame(EPOCH, counts));

    verify(pipeline).onReport(eq(view), eq("ok"), eq(3L), anyLong(), eq(WorkerState.ACTIVE));
    verify(pipeline, never()).onReport(eq(view), eq(""), eq(1L), anyLong(), eq(WorkerState.ACTIVE));
    verify(pipeline, never()).onReport(eq(view), eq("   "), eq(1L), anyLong(), eq(WorkerState.ACTIVE));
    verify(pipeline, never()).onReport(eq(view), eq("zero"), eq(0L), anyLong(), eq(WorkerState.ACTIVE));
    verify(pipeline, never()).onReport(eq(view), eq("negative"), eq(-1L), anyLong(), eq(WorkerState.ACTIVE));
  }

  @Test
  void anAllMalformedBatchDoesNotRecordAnEvaluationSample() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try {
      ReportConsumer consumer = new ReportConsumer(pipeline, EPOCH, new WorkerDetectionMetrics(registry), "app");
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
  void ignoresAnEmptyBatchWithoutTouchingThePipeline() {
    consumer().onFrame(
      WireCodec.encodeReport(
        new ReportMessage(1L, "app", TimeSource.currentTimeMillis(), EPOCH, new String[0], new long[0], 0)
      )
    );
    verify(pipeline).enabled();
    verifyNoMoreInteractions(pipeline);
  }

  @Test
  void anUnreadableFrameThrowsToTheTransportBoundary() {
    byte[] truncated = WireCodec.encodeReport(
      new ReportMessage(1L, "app", TimeSource.currentTimeMillis(), EPOCH, new String[] { "k" }, new long[] { 1L }, 1)
    ).bytes();
    WireFrame frame = new WireFrame(Arrays.copyOf(truncated, truncated.length - 1));

    assertThatThrownBy(() -> consumer().onFrame(frame)).isInstanceOf(RuntimeException.class);
    verify(pipeline, Mockito.atLeastOnce()).enabled();
    verify(pipeline, never()).onReport(
      ArgumentMatchers.any(),
      ArgumentMatchers.anyString(),
      anyLong(),
      anyLong(),
      ArgumentMatchers.any()
    );
    verifyNoMoreInteractions(pipeline);
  }

  @Test
  void aPipelineFailurePropagatesAndAbortsTheBatch() {
    lenient()
      .doThrow(new IllegalStateException("boom"))
      .when(pipeline)
      .onReport(eq(view), eq("bad"), eq(1L), anyLong(), eq(WorkerState.ACTIVE));
    Map<String, Long> counts = new LinkedHashMap<>();
    counts.put("bad", 1L);
    counts.put("good", 2L);

    assertThatThrownBy(() -> consumer().onFrame(frame(EPOCH, counts))).isInstanceOf(IllegalStateException.class);
    verify(pipeline, never()).onReport(eq(view), eq("good"), eq(2L), anyLong(), eq(WorkerState.ACTIVE));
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
