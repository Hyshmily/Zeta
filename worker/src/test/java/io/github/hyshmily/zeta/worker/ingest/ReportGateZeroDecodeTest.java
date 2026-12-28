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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.wire.ByteWriter;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

/** Header gates on {@link ReportConsumer} reject batches before array allocation or entry decoding. */
@ZetaContractTest
class ReportGateZeroDecodeTest {

  private static final String APP = "order";
  private static final long EPOCH = 7L;

  private static WireFrame undecodablePayloadFrame(String appName, long timestamp, long targetEpoch) {
    ByteWriter writer = new ByteWriter(64);
    writer.writeByte(WireFrame.TAG_REPORT);
    writer.writeString(appName);
    writer.writeLong(1L);
    writer.writeLong(timestamp);
    writer.writeLong(targetEpoch);
    writer.writeVarInt(2);
    writer.writeByte(0x7F);
    writer.writeByte(0x01);
    writer.writeByte(0x01);
    writer.writeByte(0x01);
    return new WireFrame(writer.takeBytes());
  }

  @Test
  void wrongTenantShortCircuitsBeforeDecodingEntries(VirtualClock clock) {
    DetectionPipeline pipeline = mock(DetectionPipeline.class);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try {
      ReportConsumer consumer = new ReportConsumer(pipeline, EPOCH, new WorkerDetectionMetrics(registry), APP);
      consumer.onFrame(undecodablePayloadFrame("foreign", clock.wallMillis(), EPOCH));
      verifyNoMoreInteractions(pipeline);
      assertThat(
        registry.get(WorkerDetectionMetrics.METRIC_REPORTS_DROPPED).tag("reason", "epoch").functionCounter().count()
      ).isZero();
    } finally {
      registry.close();
    }
  }

  @Test
  void disabledPipelineShortCircuitsBeforeDecodingEntries(VirtualClock clock) {
    DetectionPipeline pipeline = mock(DetectionPipeline.class);
    when(pipeline.enabled()).thenReturn(false);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try {
      ReportConsumer consumer = new ReportConsumer(pipeline, EPOCH, new WorkerDetectionMetrics(registry), APP);
      consumer.onFrame(undecodablePayloadFrame(APP, clock.wallMillis(), EPOCH));
      verify(pipeline).enabled();
      verifyNoMoreInteractions(pipeline);
      assertThat(
        registry.get(WorkerDetectionMetrics.METRIC_REPORTS_DROPPED).tag("reason", "disabled").functionCounter().count()
      ).isEqualTo(2.0d);
    } finally {
      registry.close();
    }
  }

  @Test
  void staleEpochShortCircuitsBeforeDecodingEntries(VirtualClock clock) {
    DetectionPipeline pipeline = mock(DetectionPipeline.class);
    when(pipeline.enabled()).thenReturn(true);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try {
      ReportConsumer consumer = new ReportConsumer(pipeline, EPOCH, new WorkerDetectionMetrics(registry), APP);
      consumer.onFrame(undecodablePayloadFrame(APP, clock.wallMillis(), EPOCH - 1L));
      verify(pipeline).enabled();
      verifyNoMoreInteractions(pipeline);
      assertThat(
        registry.get(WorkerDetectionMetrics.METRIC_REPORTS_DROPPED).tag("reason", "epoch").functionCounter().count()
      ).isEqualTo(1.0d);
    } finally {
      registry.close();
    }
  }

  @Test
  void acceptingHeaderAttemptsEntryDecodeAndFailsOnCorruptPayload(VirtualClock clock) {
    DetectionPipeline pipeline = mock(DetectionPipeline.class);
    when(pipeline.enabled()).thenReturn(true);
    ReportConsumer consumer = new ReportConsumer(pipeline, EPOCH, new WorkerDetectionMetrics(null), APP);
    assertThatThrownBy(() -> consumer.onFrame(undecodablePayloadFrame(APP, clock.wallMillis(), EPOCH))).isInstanceOf(
      RuntimeException.class
    );
  }
}
