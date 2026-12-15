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
package io.github.hyshmily.zeta.transport.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.transport.TransportProperties;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Tests for {@link TransportTuning}: what the deployment set, and what the permit derives to. */
class TransportTuningTest {

  @Test
  void theDefaultPropertiesBoundBothSessionQueuesAndPermitPingsBelowTheInterval() {
    TransportTuning tuning = TransportTuning.of(new TransportProperties());

    assertThat(tuning.outboundCapacity()).isEqualTo(256);
    assertThat(tuning.outboundQueueBytes()).isEqualTo(1024 * 1024);
    assertThat(tuning.flowControlWindowBytes()).isEqualTo(256 * 1024);
    assertThat(tuning.keepAliveMillis()).isEqualTo(30_000L);
    // A quarter-interval margin: a client pings from its last read, so its ping can arrive
    // slightly early relative to the server's receipt and must still be accepted.
    assertThat(tuning.permitKeepAliveMillis()).isEqualTo(22_500L);
    assertThat(tuning.permitKeepAliveMillis()).isLessThan(tuning.keepAliveMillis());
  }

  @Test
  void ofResolvesEveryPropertyAndDerivesThePermit() {
    TransportProperties grpc = new TransportProperties();
    grpc.setMaxInboundMessageBytes(2 * 1024 * 1024);
    grpc.setOutboundQueue(32);
    grpc.setOutboundQueueBytes(64 * 1024);
    grpc.setFlowControlWindow(128 * 1024);
    grpc.setKeepAliveTime(Duration.ofSeconds(10));
    grpc.setKeepAliveTimeout(Duration.ofSeconds(3));
    grpc.setKeepAliveWithoutCalls(false);

    TransportTuning tuning = TransportTuning.of(grpc);

    assertThat(tuning.maxInboundMessageBytes()).isEqualTo(2 * 1024 * 1024);
    assertThat(tuning.outboundCapacity()).isEqualTo(32);
    assertThat(tuning.outboundQueueBytes()).isEqualTo(64 * 1024);
    assertThat(tuning.flowControlWindowBytes()).isEqualTo(128 * 1024);
    assertThat(tuning.keepAliveMillis()).isEqualTo(10_000L);
    assertThat(tuning.keepAliveTimeoutMillis()).isEqualTo(3_000L);
    assertThat(tuning.keepAliveWithoutCalls()).isFalse();
    // 10 s is Netty's floor, so the smallest accepted interval still leaves a 2.5 s margin.
    assertThat(tuning.permitKeepAliveMillis()).isEqualTo(7_500L);
  }

  @Test
  void aPermitNeverReachesTheIntervalItself() {
    TransportProperties grpc = new TransportProperties();
    grpc.setKeepAliveTime(Duration.ofSeconds(10));

    // The margin is at least one millisecond, so the permit stays below the ping interval instead
    // of letting a ping that arrives a hair early trip the server's limiter.
    assertThat(TransportTuning.of(grpc).permitKeepAliveMillis()).isEqualTo(7_500L);
    assertThat(TransportTuning.of(grpc).permitKeepAliveMillis()).isLessThan(10_000L);
  }

  @Test
  void theRecordRejectsValuesThatBypassTheDerivedPermit() {
    assertThatThrownBy(() ->
      new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 30_000L)
    )
      .as("a permit equal to the ping interval would reject every ping from an in-sync peer")
      .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new TransportTuning(512, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 22_500L)
    )
      .as("the frame limit is bounded by the wire frame ceiling")
      .isInstanceOf(IllegalArgumentException.class);
  }
}
